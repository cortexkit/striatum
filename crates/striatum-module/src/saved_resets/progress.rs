//! What happens with the question about each provider: one at a time, a wait
//! with an end, and a rest after it. Pure state with the time passed in.

use std::collections::BTreeMap;

use serde_json::Value;

use super::{Asked, Question, RETRY_MS};

/// How long callers wait for a reading that opens an account. Counted from the
/// first question, so a repeated one doesn't make the wait longer.
pub(super) const WAIT_MS: i64 = 60_000;
/// How long a provider rests after a wait, or after a "none" without a time.
pub(super) const REST_MS: i64 = 5 * 60_000;

/// The percent used in each window of each account, to notice new readings.
pub(crate) type UsedPercents = BTreeMap<String, BTreeMap<String, u64>>;

/// A provider whose confirmed limits are all that stands in a request's way.
#[derive(Debug, Clone)]
pub(crate) struct Candidate {
    pub question: Question,
    /// At least one of the accounts shows a saved reset.
    pub has_saved_reset: bool,
    /// False for upkeep: it may wait for a reset that is on its way, but it
    /// doesn't have one used.
    pub may_ask: bool,
    pub used: UsedPercents,
}

/// The caller is told to come back at this time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Wait {
    pub retry_at_ms: i64,
}

#[derive(Debug)]
pub(super) enum Step {
    Refuse,
    Wait(Wait),
    Ask { wait: Wait, asked: Asked },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Answer {
    Used,
    None {
        reason: String,
        retry_after_ms: Option<i64>,
    },
    /// The connection broke or the time was over. It says nothing about a use.
    Lost,
}

impl Answer {
    /// An outcome that this version doesn't know counts as `none`, and so does
    /// an error or a reply that can't be read: `insula` has answered, and
    /// asking the same again wouldn't change it.
    pub(super) fn decode(reply: &Value) -> Self {
        let result = &reply["result"];
        if result["outcome"] == "used" {
            return Self::Used;
        }
        Self::None {
            reason: result["reason"].as_str().unwrap_or("failed").to_owned(),
            retry_after_ms: result["retry_after_ms"]
                .as_u64()
                .and_then(|wait| i64::try_from(wait).ok()),
        }
    }

    pub(super) fn describe(&self) -> String {
        match self {
            Self::Used => "used".into(),
            Self::None { reason, .. } => format!("not used ({reason})"),
            Self::Lost => "no answer".into(),
        }
    }
}

#[derive(Debug)]
enum Sent {
    /// The question with this number has no answer yet.
    Running(u64),
    Lost {
        sent_at_ms: i64,
    },
    Used,
}

#[derive(Debug)]
enum Phase {
    Waiting {
        until_ms: i64,
        sent_at_ms: i64,
        sent: Sent,
        accounts: Vec<String>,
        used: UsedPercents,
    },
    Resting {
        until_ms: i64,
        /// The readings at the question. A new one ends the rest. `None` after
        /// a use: the reading of the reset itself must not end it.
        used: Option<UsedPercents>,
    },
}

#[derive(Debug, Default)]
pub(super) struct Progress {
    providers: BTreeMap<String, Phase>,
    last_number: u64,
}

impl Progress {
    pub(super) fn step(&mut self, candidate: &Candidate, now_ms: i64) -> Step {
        let provider = &candidate.question.provider;
        self.end_wait(provider, now_ms);
        let wait = Wait {
            retry_at_ms: now_ms.saturating_add(RETRY_MS),
        };
        match self.providers.get(provider) {
            Some(Phase::Waiting {
                until_ms,
                sent,
                accounts,
                ..
            }) => {
                // The reading after a use can show the reset gone before it
                // shows the limit back. Its own account keeps waiting then.
                if !candidate.has_saved_reset
                    && !accounts
                        .iter()
                        .any(|account| candidate.question.credential_refs.contains(account))
                {
                    return Step::Refuse;
                }
                match sent {
                    Sent::Lost { sent_at_ms }
                        if candidate.may_ask
                            && candidate.has_saved_reset
                            && now_ms.saturating_sub(*sent_at_ms) >= RETRY_MS =>
                    {
                        let until_ms = *until_ms;
                        self.ask(candidate, now_ms, until_ms, wait)
                    }
                    _ => Step::Wait(wait),
                }
            }
            Some(Phase::Resting { until_ms, used })
                if now_ms < *until_ms
                    && !used
                        .as_ref()
                        .is_some_and(|used| changed(used, &candidate.used)) =>
            {
                Step::Refuse
            }
            _ if candidate.may_ask && candidate.has_saved_reset => {
                self.ask(candidate, now_ms, now_ms.saturating_add(WAIT_MS), wait)
            }
            _ => Step::Refuse,
        }
    }

    fn ask(&mut self, candidate: &Candidate, now_ms: i64, until_ms: i64, wait: Wait) -> Step {
        self.last_number += 1;
        let number = self.last_number;
        self.providers.insert(
            candidate.question.provider.clone(),
            Phase::Waiting {
                until_ms,
                sent_at_ms: now_ms,
                sent: Sent::Running(number),
                accounts: candidate.question.credential_refs.clone(),
                used: candidate.used.clone(),
            },
        );
        Step::Ask {
            wait,
            asked: Asked {
                number,
                question: candidate.question.clone(),
            },
        }
    }

    /// A wait that is over turns into a rest, whether a use didn't show up in
    /// a reading or no answer came.
    fn end_wait(&mut self, provider: &str, now_ms: i64) {
        let Some(phase) = self.providers.get_mut(provider) else {
            return;
        };
        if let Phase::Waiting {
            until_ms,
            sent,
            used,
            ..
        } = phase
        {
            if now_ms >= *until_ms {
                *phase = Phase::Resting {
                    until_ms: until_ms.saturating_add(REST_MS),
                    used: (!matches!(sent, Sent::Used)).then(|| std::mem::take(used)),
                };
            }
        }
    }

    pub(super) fn answered(&mut self, provider: &str, answered: u64, answer: &Answer, now_ms: i64) {
        self.end_wait(provider, now_ms);
        let Some(phase) = self.providers.get_mut(provider) else {
            return;
        };
        let Phase::Waiting {
            sent,
            sent_at_ms,
            used,
            ..
        } = phase
        else {
            return;
        };
        if !matches!(sent, Sent::Running(number) if *number == answered) {
            return;
        }
        match answer {
            Answer::Used => *sent = Sent::Used,
            Answer::Lost => {
                *sent = Sent::Lost {
                    sent_at_ms: *sent_at_ms,
                }
            }
            Answer::None { retry_after_ms, .. } => {
                *phase = Phase::Resting {
                    until_ms: now_ms.saturating_add(retry_after_ms.unwrap_or(REST_MS)),
                    used: Some(std::mem::take(used)),
                }
            }
        }
    }
}

/// Whether a reading that both know shows another percent. An account that
/// only one of them has says nothing.
fn changed(before: &UsedPercents, now: &UsedPercents) -> bool {
    before
        .iter()
        .any(|(account, used)| now.get(account).is_some_and(|new| new != used))
}
