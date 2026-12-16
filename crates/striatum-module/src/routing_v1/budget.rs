//! Spending checks sit between two allocator commands, never inside one.

mod estimate;
#[cfg(test)]
mod key_tests;
mod transport;

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};

use cortexkit_role_budget::{Kind, SpendLimitReached, Verdict, VerdictRequest};
use cortexkit_role_routing::account::BudgetHold;
use cortexkit_role_routing::account_continue::ContinueHold;
use cortexkit_role_routing::errors::{Refusal, RefusalCode};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use striatum_core::ModelFact;

use super::accounts::AdmissionError;
use super::Caller;
use crate::account_selection::OpReply;
use crate::route_transport::AttributedAgent;

type Key = (String, String);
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
    standing: HashMap<Key, Standing>,
    holds: HashMap<Key, RunHold>,
    continuation_pending: HashMap<Key, Standing>,
    unpriced: HashSet<(String, String)>,
}

#[derive(Clone, Debug)]
struct RunHold {
    hold: BudgetHold,
    paid_moves: u64,
}

#[derive(Clone, Debug)]
struct Standing {
    proposal: Proposal,
    request: VerdictRequest,
    estimate: Estimate,
    limit: SpendLimitReached,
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
    },
    Commit {
        proposal: Proposal,
        hold: Option<BudgetHold>,
        estimate: Estimate,
        changed: Arc<AtomicBool>,
    },
    Hold(SpendLimitReached),
}

#[derive(Clone, Debug)]
struct Proposal {
    decision_id: String,
    credential_id: String,
    account_id: String,
    fingerprint: String,
    admission_body: Option<String>,
    select_id: Option<String>,
    fact: Option<ModelFact>,
    input_tokens: u64,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct Estimate {
    pub(crate) rule: &'static str,
    pub(crate) nanos: u64,
}

const CODE: &str = "spend_limit_reached";
const MESSAGE: &str = "The configured spending limit was reached.";

fn refusal(detail: &SpendLimitReached) -> Refusal {
    Refusal::with(RefusalCode::parse(CODE), MESSAGE, detail)
}

fn moved() -> Refusal {
    Refusal::new(
        RefusalCode::parse("account_selection_unavailable"),
        "The chosen login changed while routing was checking the spending limit. Retry the admission.",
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

fn continuation_budget_key(run: &str, paid_moves: u64) -> String {
    let key = format!("{run}:continue-{}", paid_moves.saturating_add(1));
    if key.len() <= 128 {
        key
    } else {
        format!("continue-{:x}", Sha256::digest(key))
    }
}

impl Pass {
    pub(crate) fn note_paid_credits(&self, uses_paid_credits: bool) {
        if let Phase::Propose { paid_credits, .. } = &self.phase {
            paid_credits.store(uses_paid_credits, Ordering::Relaxed);
        }
    }

    pub(crate) fn rolled_back(&self) -> bool {
        match &self.phase {
            Phase::Propose { output, .. } => output.lock().unwrap().is_some(),
            Phase::Commit { changed, .. } => changed.load(Ordering::Relaxed),
            Phase::Hold(_) => false,
        }
    }

    pub(crate) fn admission_body(&self, body: &str) -> Option<Refusal> {
        let Phase::Propose {
            output,
            admission_body,
            standing,
            ..
        } = &self.phase
        else {
            return None;
        };
        if let Some(prior) = standing {
            if prior.admission_body.as_deref() != Some(body) {
                return Some(admission_conflict());
            }
            // A paused admission asks the card's original question even when
            // the roster no longer has a suitable login. An allow still has
            // to pass the allocator again before any spend can start.
            *output.lock().unwrap() = Some(prior.clone());
            return Some(moved());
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

    pub(crate) fn continuation_hold(&self) -> Option<ContinueHold> {
        let Phase::Hold(detail) = &self.phase else {
            return None;
        };
        let mut hold = ContinueHold::new(CODE, json!(detail));
        hold.until_ms = Some(detail.limit.resets_at_ms);
        Some(hold)
    }

    pub(crate) fn check(
        &self,
        result: &Value,
        fingerprint: &str,
        select_id: Option<&str>,
        price_inputs: impl FnOnce() -> (Option<ModelFact>, u64),
    ) -> Result<(), AdmissionError> {
        // A replay didn't run the allocator, and its standing answer needs
        // neither another verdict nor a new ledger entry.
        if result["reason"]["decision_id"] != self.decision_id {
            return Ok(());
        }
        let account = &result["account"];
        let credential_id = account["credential_id"].as_str().unwrap_or_default();
        let account_id = account["account_id"].as_str().unwrap_or_default();
        match &self.phase {
            Phase::Propose {
                output,
                admission_body,
                paid_credits,
                ..
            } => {
                let metered = account["method"]
                    .as_str()
                    .is_some_and(striatum_core::billing::is_api_metered_auth_method);
                if !metered && !paid_credits.load(Ordering::Relaxed) {
                    return Ok(());
                }
                let (fact, input_tokens) = price_inputs();
                if fact.as_ref().is_some_and(estimate::is_explicitly_free) {
                    return Ok(());
                }
                *output.lock().unwrap() = Some(Proposal {
                    decision_id: self.decision_id.clone(),
                    credential_id: credential_id.into(),
                    account_id: account_id.into(),
                    fingerprint: fingerprint.into(),
                    admission_body: admission_body.get().cloned(),
                    select_id: select_id.map(str::to_owned),
                    fact,
                    input_tokens,
                });
                Err(AdmissionError::Budget)
            }
            Phase::Commit {
                proposal, changed, ..
            } => {
                let matches_proposal = credential_id == proposal.credential_id
                    && account_id == proposal.account_id
                    && fingerprint == proposal.fingerprint;
                changed.store(!matches_proposal, Ordering::Relaxed);
                if matches_proposal {
                    Ok(())
                } else {
                    Err(AdmissionError::Budget)
                }
            }
            Phase::Hold(_) => Err(AdmissionError::Budget),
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
    pub(super) fn owner_for_test(&self) -> Option<String> {
        self.1.owner_for_test()
    }

    pub(crate) async fn admit<R: AllocationReply>(
        &self,
        key: Key,
        surface: Surface,
        original: Key,
        caller: &Caller,
        store: &striatum_store::SqliteRouteStateStore,
        allocate: impl Fn(Pass) -> R,
    ) -> R {
        let continuation = surface == Surface::Continuation;
        let flight = {
            let mut state = self.0.lock().unwrap();
            state.flights.retain(|_, flight| flight.strong_count() != 0);
            state
                .flights
                .get(&original)
                .and_then(Weak::upgrade)
                .unwrap_or_else(|| {
                    let flight = Arc::new(Flight::default());
                    state
                        .flights
                        .insert(original.clone(), Arc::downgrade(&flight));
                    flight
                })
        };
        // Serialize budget work for one run, not the allocator. Other requests may
        // use the writer and the same budget owner while a verdict is pending.
        let _attempt = flight.lock().await;
        let now = crate::now_ms();
        let (previous, existing_hold) = {
            let mut state = self.0.lock().unwrap();
            state.holds.retain(|_, run| run.hold.expires_at_ms > now);
            // Only an open card stands for an admission: budget/v1 checks a
            // repeated refusal again, so a raised limit admits the same run.
            state
                .standing
                .retain(|_, standing| standing.limit.card_id.is_some());
            (
                if continuation {
                    state.continuation_pending.get(&original)
                } else {
                    state.standing.get(&key)
                }
                .cloned(),
                state.holds.get(&original).cloned(),
            )
        };
        let candidate = Arc::new(Mutex::new(None));
        let pass = Pass {
            decision_id: previous.as_ref().map_or_else(
                || crate::account_selection::new_id("acd"),
                |prior| prior.proposal.decision_id.clone(),
            ),
            phase: Phase::Propose {
                output: candidate.clone(),
                admission_body: Arc::new(OnceLock::new()),
                standing: previous
                    .as_ref()
                    .filter(|_| !continuation)
                    .map(|prior| prior.proposal.clone()),
                paid_credits: Arc::default(),
            },
        };
        let reply = allocate(pass);
        let Some(mut proposal) = candidate
            .lock()
            .unwrap()
            .take()
            .filter(|_| reply.is_error())
        else {
            return reply;
        };
        let (request, estimate) = if let Some(prior) = previous {
            if !continuation && prior.proposal.fingerprint != proposal.fingerprint {
                return R::refused(admission_conflict());
            }
            // Ask the card's original question, even if a different login has
            // become the best placement since the card was opened.
            if continuation {
                proposal.credential_id = prior.proposal.credential_id;
                proposal.account_id = prior.proposal.account_id;
            } else {
                proposal = prior.proposal;
            }
            (prior.request, prior.estimate)
        } else {
            let estimate = self.estimate(&proposal, store);
            // Budget matches priced spend to the original run id. Under
            // budget/v1's repeat rule, a no-hold allow is checked again, but
            // an allow that placed a hold (even if we timed out) replays it.
            let request_id = if let Some(run) = existing_hold.as_ref().filter(|_| continuation) {
                continuation_budget_key(&original.1, run.paid_moves)
            } else {
                original.1.clone()
            };
            if request_id.is_empty()
                || request_id.len() > 128
                || !request_id.bytes().all(|byte| (0x21..=0x7e).contains(&byte))
            {
                return R::refused(Refusal::invalid_request(
                    "admission_id",
                    "a spending admission id must be 1–128 printable ASCII bytes",
                ));
            }
            let mut request = VerdictRequest::new(request_id, Kind::Model, estimate.nanos);
            request.decision_id = Some(
                if surface == Surface::RoutingV1 {
                    proposal.select_id.as_ref().unwrap_or(&proposal.decision_id)
                } else {
                    &proposal.decision_id
                }
                .clone(),
            );
            request.credential_id = Some(proposal.credential_id.clone());
            request.agent_id = caller.attributed_agent().map(|agent| match agent {
                AttributedAgent::AgentId(id) | AttributedAgent::OnBehalfOfAgent(id) => id.clone(),
            });
            request.project_id = caller
                .scope
                .as_ref()
                .and_then(|scope| scope.project_id.clone());
            request.hold_id = continuation
                .then(|| existing_hold.as_ref().map(|run| run.hold.hold_id.clone()))
                .flatten();
            (request, estimate)
        };

        let (endpoint, verdict) = self.1.verdict(&request).await;
        let limit = match &verdict {
            Some(Verdict::Refuse { limit }) => Some(SpendLimitReached::new(limit.clone())),
            Some(Verdict::Pending { limit, card_id }) => {
                Some(SpendLimitReached::new(limit.clone()).with_card_id(card_id))
            }
            _ => None,
        };
        if let Some(limit) = limit {
            if continuation {
                let mut state = self.0.lock().unwrap();
                if limit.card_id.is_some() {
                    state.continuation_pending.insert(
                        original,
                        Standing {
                            proposal: proposal.clone(),
                            request,
                            estimate,
                            limit: limit.clone(),
                        },
                    );
                } else {
                    state.continuation_pending.remove(&original);
                }
                drop(state);
                return allocate(Pass {
                    decision_id: proposal.decision_id,
                    phase: Phase::Hold(limit),
                });
            }
            let answer = refusal(&limit);
            let mut state = self.0.lock().unwrap();
            if limit.card_id.is_some() {
                state.standing.insert(
                    key,
                    Standing {
                        proposal,
                        request,
                        estimate,
                        limit,
                    },
                );
            } else {
                state.standing.remove(&key);
            }
            return R::refused(answer);
        }
        let hold = match verdict {
            Some(Verdict::Allow {
                hold_id: Some(id),
                hold_expires_at_ms: Some(expires),
            }) => Some(BudgetHold::new(id, expires)),
            _ => None,
        };
        let changed = Arc::new(AtomicBool::new(false));
        let answer = allocate(Pass {
            decision_id: proposal.decision_id.clone(),
            phase: Phase::Commit {
                proposal,
                hold: hold.clone(),
                estimate,
                changed: changed.clone(),
            },
        });
        if !answer.placed(continuation) {
            if let (Some(endpoint), Some(hold)) = (endpoint, &hold) {
                // Releasing an extension of the still-running original hold
                // would close that hold, not just undo this continuation.
                if request.hold_id.as_ref() != Some(&hold.hold_id) {
                    self.1.release(endpoint, &hold.hold_id).await;
                }
            }
            // A new credential cannot reuse this verdict's request id safely:
            // the owner may replay the first credential's verdict after release.
            return if changed.load(Ordering::Relaxed) {
                R::refused(moved())
            } else {
                answer
            };
        }
        let mut state = self.0.lock().unwrap();
        state.standing.remove(&key);
        if continuation {
            state.continuation_pending.remove(&original);
        }
        if let Some(hold) = hold {
            let paid_moves = existing_hold
                .filter(|_| continuation)
                .map_or(u64::from(continuation), |run| {
                    run.paid_moves.saturating_add(1)
                });
            state.holds.insert(original, RunHold { hold, paid_moves });
        } else if continuation {
            if let Some(run) = state.holds.get_mut(&original) {
                run.paid_moves = run.paid_moves.saturating_add(1);
            }
        }
        answer
    }
}
