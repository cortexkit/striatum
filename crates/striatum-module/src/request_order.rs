//! The order in which one connection's requests about an admission take effect.
//!
//! Every request runs in a task of its own. A runner's cancellation can
//! therefore overtake the question that it cancels: it finds nothing to end,
//! and nobody ends the grant that comes afterwards. So a cancellation starts
//! only once the questions that arrived before it are answered, and a question
//! starts only once the cancellations that arrived before it are done. A release
//! can overtake a linked alternate-key question: it cannot release a reservation
//! that doesn't exist yet. If the question later grants a reservation, the runner
//! is responsible for returning its spending hold before releasing the admission.
//!
//! The frame loop notes each arrival before it starts the request's task. What
//! a request is about is known only after its body was read, away from that
//! loop. Until then, a later request of the same principal that could depend on
//! it waits for the reading alone.
//!
//! This only decides when a request starts. What it may do is checked
//! afterwards, by the same rules as without a wait.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use serde_json::Value;
use tokio::sync::Notify;

use crate::account_selection::{ACCOUNT_FOR_OP, ACCOUNT_OBSERVE_OP, ACCOUNT_RELEASE_OP};
use crate::routing_v1::budget::asks_before_answering;

/// The arrivals on one connection that a later request may have to wait for.
/// Clones share them.
#[derive(Debug, Clone, Default)]
pub(crate) struct ArrivalOrder(Arc<Shared>);

#[derive(Debug, Default)]
struct Shared {
    arrivals: Mutex<Arrivals>,
    /// Notified when an arrival was read or is over.
    changed: Notify,
}

#[derive(Debug, Default)]
struct Arrivals {
    next: u64,
    /// By arrival. An entry goes when its request is over, or earlier when
    /// nothing has to wait for that request.
    pending: BTreeMap<u64, Pending>,
}

#[derive(Debug)]
struct Pending {
    /// Whom the daemon attested on the request's route. Requests about one
    /// admission can come on different routes of the same module.
    principal: String,
    /// `None` until the request's body was read.
    step: Option<Step>,
}

/// What a request does to the admission that it names.
#[derive(Debug, PartialEq, Eq)]
struct Step {
    admission_id: String,
    kind: StepKind,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum StepKind {
    Question,
    LinkedQuestion,
    Release,
    Finish,
}

impl StepKind {
    fn ends(self) -> bool {
        matches!(self, Self::Release | Self::Finish)
    }
}

impl Step {
    /// `None` for a request whose order doesn't matter. A `continue` question is
    /// about a run in progress, not about an admission that could be cancelled.
    fn of(request: &Value) -> Option<Self> {
        let params = &request["params"];
        let kind = match request["method"].as_str()? {
            ACCOUNT_FOR_OP if asks_before_answering(params) => {
                if params.get("other_key").is_some()
                    && params["mode"].as_str().is_none_or(|mode| mode == "admit")
                {
                    StepKind::LinkedQuestion
                } else {
                    StepKind::Question
                }
            }
            ACCOUNT_RELEASE_OP => StepKind::Release,
            ACCOUNT_OBSERVE_OP if params["kind"] == "run_finished" => StepKind::Finish,
            _ => return None,
        };
        Some(Self {
            admission_id: params["admission_id"].as_str()?.to_owned(),
            kind,
        })
    }

    /// Two questions about one admission need no order here: the spending check
    /// already takes them one at a time, and a repeat gets the first answer.
    fn waits_for(&self, earlier: &Self) -> bool {
        self.admission_id == earlier.admission_id
            && (self.kind.ends() || earlier.kind.ends())
            && !matches!(
                (self.kind, earlier.kind),
                (StepKind::Release, StepKind::LinkedQuestion)
            )
    }
}

impl Arrivals {
    fn may_start(&self, at: u64) -> bool {
        let Some(own) = self.pending.get(&at) else {
            return true;
        };
        let Some(step) = &own.step else {
            return false;
        };
        !self.pending.range(..at).any(|(_, earlier)| {
            earlier.principal == own.principal
                && earlier
                    .step
                    .as_ref()
                    .is_none_or(|earlier| step.waits_for(earlier))
        })
    }
}

impl ArrivalOrder {
    /// Note a request of `principal`. Call this in the order of the frames.
    pub(crate) fn arrive(&self, principal: &str) -> Arrival {
        let mut arrivals = self.arrivals();
        let at = arrivals.next;
        arrivals.next += 1;
        arrivals.pending.insert(
            at,
            Pending {
                principal: principal.to_owned(),
                step: None,
            },
        );
        drop(arrivals);
        Arrival {
            order: self.clone(),
            at,
        }
    }

    fn arrivals(&self) -> MutexGuard<'_, Arrivals> {
        // An arrival also ends while its handler panics, and a second panic
        // there would end the process.
        self.0
            .arrivals
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// How many requests were read and wait for an earlier one.
    #[cfg(test)]
    pub(crate) fn waiting(&self) -> usize {
        let arrivals = self.arrivals();
        arrivals
            .pending
            .iter()
            .filter(|(at, pending)| pending.step.is_some() && !arrivals.may_start(**at))
            .count()
    }

    #[cfg(test)]
    pub(crate) fn pending(&self) -> usize {
        self.arrivals().pending.len()
    }
}

/// One request's place in the order. Later requests wait for it until it is
/// dropped, so it must be kept until the request is answered.
#[derive(Debug)]
pub(crate) struct Arrival {
    order: ArrivalOrder,
    at: u64,
}

impl Arrival {
    /// Tell what the request is about, once its body was read; `Value::Null`
    /// for an unreadable one. Returns whether it may start at once. Otherwise
    /// [`Self::turn`] waits until it may.
    pub(crate) fn read(&self, request: &Value) -> bool {
        let step = Step::of(request);
        let mut arrivals = self.order.arrivals();
        if step.is_none() {
            arrivals.pending.remove(&self.at);
        } else if let Some(own) = arrivals.pending.get_mut(&self.at) {
            own.step = step;
        }
        let may_start = arrivals.may_start(self.at);
        drop(arrivals);
        self.order.0.changed.notify_waiters();
        may_start
    }

    /// Wait until the request may start. Only requests that arrived earlier are
    /// waited for, so two requests never wait for each other.
    pub(crate) async fn turn(&self) {
        loop {
            // Created before the check, so a change right after it still counts.
            let changed = self.order.0.changed.notified();
            if self.order.arrivals().may_start(self.at) {
                return;
            }
            changed.await;
        }
    }
}

impl Drop for Arrival {
    fn drop(&mut self) {
        let removed = self.order.arrivals().pending.remove(&self.at);
        if removed.is_some() {
            self.order.0.changed.notify_waiters();
        }
    }
}

#[cfg(test)]
#[path = "request_order_tests.rs"]
mod tests;
