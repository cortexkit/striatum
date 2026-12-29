//! What happens with the question about each provider: one at a time, a wait
//! with an end, and a rest after it. Pure state with the time passed in.
//!
//! A provider may confirm a limit only by refusing a request. When every
//! reading stands at 100 % and nothing was refused, nobody sends anything, and
//! `insula` answers that an account has room. Only after that answer, one
//! request at a time goes to such an account. Its refusal is the confirmed
//! limit with which the next question is asked.

use std::collections::BTreeMap;

use serde_json::Value;

use super::{Asked, Question, RETRY_MS};

/// How long callers wait for a reading that opens an account. Counted from the
/// first question, so a repeated one doesn't make the wait longer.
pub(super) const WAIT_MS: i64 = 60_000;
/// How long a provider rests after a wait, or after a "none" without a time.
pub(super) const REST_MS: i64 = 5 * 60_000;

/// The state of each account as numbers per name: the percent used in each
/// window, and whether the provider has refused it. A change says that the last
/// answer may no longer hold.
pub(crate) type AccountStates = BTreeMap<String, BTreeMap<String, u64>>;

/// A provider whose confirmed limits are all that stands in a request's way.
#[derive(Debug, Clone)]
pub(crate) struct Candidate {
    pub question: Question,
    /// At least one of the accounts shows a saved reset.
    pub has_saved_reset: bool,
    /// False for background work that nobody waits for, and for a model that
    /// routing picked by itself: they may wait for a reset that is on its way,
    /// but they don't have one used.
    pub may_ask: bool,
    /// The accounts that stand at the limit by their reading only, without a
    /// refusal of the provider and without bought credit that a request could
    /// spend. Empty for a request that isn't let through to them.
    pub unconfirmed: Vec<String>,
    /// Every account in the request's way, also those that the question had no
    /// room for.
    pub states: AccountStates,
}

/// The caller is told to come back at this time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Wait {
    pub retry_at_ms: i64,
}

/// What a request does instead of ending.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Help {
    Wait(Wait),
    /// Send this one request to the account with this credential.
    LetThrough(String),
}

/// The accounts of a question that was answered with "an account has room".
#[derive(Clone, Debug)]
struct Room {
    accounts: Vec<String>,
    /// The end of the first question's wait. Until then other requests wait for
    /// what happens to the one that was let through.
    wait_until_ms: i64,
    /// Which request went to an account, and when.
    let_through: BTreeMap<String, (String, i64)>,
}

#[derive(Debug)]
pub(super) enum Step {
    Refuse,
    Wait(Wait),
    Ask { wait: Wait, asked: Asked },
}

pub(super) enum Observed {
    Pass,
    Help(Help),
    NeedsReset,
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

#[derive(Clone, Debug)]
enum Sent {
    /// The question with this number has no answer yet.
    Running(u64),
    Lost {
        sent_at_ms: i64,
    },
    Used,
}

#[derive(Clone, Debug)]
enum Phase {
    Waiting {
        until_ms: i64,
        sent_at_ms: i64,
        sent: Sent,
        accounts: Vec<String>,
        states: AccountStates,
    },
    Resting {
        until_ms: i64,
        /// The accounts at the question. A change ends the rest. `None` after a
        /// use: the reading of the reset itself must not end it.
        states: Option<AccountStates>,
        room: Option<Room>,
    },
}

#[derive(Clone, Debug, Default)]
pub(super) struct Progress {
    providers: BTreeMap<String, Phase>,
    last_number: u64,
}

impl Progress {
    pub(super) fn observe(&self, candidate: &Candidate, now_ms: i64) -> Observed {
        let may_ask = candidate.may_ask && candidate.has_saved_reset;
        match self.providers.get(&candidate.question.provider) {
            Some(Phase::Waiting {
                until_ms,
                accounts,
                sent,
                ..
            }) if now_ms < *until_ms => {
                if !Self::waiting_applies(candidate, accounts) {
                    return Observed::Pass;
                }
                if matches!(sent, Sent::Lost { sent_at_ms }
                    if may_ask && now_ms.saturating_sub(*sent_at_ms) >= RETRY_MS)
                {
                    return Observed::NeedsReset;
                }
                Observed::Help(Help::Wait(Wait {
                    retry_at_ms: now_ms.saturating_add(RETRY_MS),
                }))
            }
            Some(Phase::Waiting {
                until_ms,
                sent,
                states,
                ..
            }) if now_ms < until_ms.saturating_add(REST_MS)
                && (matches!(sent, Sent::Used) || !changed(states, &candidate.states)) =>
            {
                Observed::Pass
            }
            Some(Phase::Resting {
                until_ms,
                states,
                room,
                ..
            }) if now_ms < *until_ms => {
                if may_ask
                    && states
                        .as_ref()
                        .is_some_and(|states| changed(states, &candidate.states))
                {
                    Observed::NeedsReset
                } else {
                    room.as_ref()
                        .and_then(|room| Self::room_help(room, candidate, None, now_ms))
                        .map_or(Observed::Pass, Observed::Help)
                }
            }
            _ if may_ask => Observed::NeedsReset,
            _ => Observed::Pass,
        }
    }

    fn waiting_applies(candidate: &Candidate, accounts: &[String]) -> bool {
        candidate.has_saved_reset
            || accounts
                .iter()
                .any(|account| candidate.states.contains_key(account))
    }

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
                // shows the limit back. Its own account keeps waiting then,
                // also when a new question would leave it out for others.
                if !Self::waiting_applies(candidate, accounts) {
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
            Some(Phase::Resting {
                until_ms, states, ..
            }) if now_ms < *until_ms
                && !states
                    .as_ref()
                    .is_some_and(|states| changed(states, &candidate.states)) =>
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
        // The answer says nothing about an account that the question left out,
        // so a change there doesn't end the rest after it.
        let mut states = candidate.states.clone();
        states.retain(|account, _| candidate.question.credential_refs.contains(account));
        self.providers.insert(
            candidate.question.provider.clone(),
            Phase::Waiting {
                until_ms,
                sent_at_ms: now_ms,
                sent: Sent::Running(number),
                accounts: candidate.question.credential_refs.clone(),
                states,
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
            states,
            ..
        } = phase
        {
            if now_ms >= *until_ms {
                *phase = Phase::Resting {
                    until_ms: until_ms.saturating_add(REST_MS),
                    states: (!matches!(sent, Sent::Used)).then(|| std::mem::take(states)),
                    room: None,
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
            until_ms: wait_until_ms,
            sent,
            sent_at_ms,
            accounts,
            states,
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
            Answer::None {
                reason,
                retry_after_ms,
            } => {
                let room = (reason == "account_has_room").then(|| Room {
                    accounts: std::mem::take(accounts),
                    wait_until_ms: *wait_until_ms,
                    let_through: BTreeMap::new(),
                });
                *phase = Phase::Resting {
                    until_ms: now_ms.saturating_add(retry_after_ms.unwrap_or(REST_MS)),
                    states: Some(std::mem::take(states)),
                    room,
                }
            }
        }
    }

    /// After "an account has room": send the request `owner` to one of the
    /// accounts that only their reading closes, or let it wait for another
    /// request that is on its way to one. An account gets the next request only
    /// when the last one had the time to be refused. Without an owner nothing is
    /// taken: a selection only asks whether its request could go.
    pub(super) fn let_through(
        &mut self,
        candidate: &Candidate,
        owner: Option<&str>,
        now_ms: i64,
    ) -> Option<Help> {
        let Some(Phase::Resting {
            until_ms,
            room: Some(room),
            ..
        }) = self.providers.get_mut(&candidate.question.provider)
        else {
            return None;
        };
        if now_ms >= *until_ms {
            return None;
        }
        let help = Self::room_help(room, candidate, owner, now_ms)?;
        if let (Help::LetThrough(account), Some(owner)) = (&help, owner) {
            room.let_through
                .insert(account.clone(), (owner.to_owned(), now_ms));
        }
        Some(help)
    }

    fn room_help(
        room: &Room,
        candidate: &Candidate,
        owner: Option<&str>,
        now_ms: i64,
    ) -> Option<Help> {
        let mut waiting = false;
        for account in &candidate.unconfirmed {
            if !room.accounts.contains(account) {
                continue;
            }
            match room.let_through.get(account) {
                Some((other, at))
                    if Some(other.as_str()) != owner && now_ms.saturating_sub(*at) < WAIT_MS =>
                {
                    waiting = true;
                }
                _ => {
                    return Some(Help::LetThrough(account.clone()));
                }
            }
        }
        (waiting && now_ms < room.wait_until_ms).then_some(Help::Wait(Wait {
            retry_at_ms: now_ms.saturating_add(RETRY_MS),
        }))
    }

    /// The request that was let through got no account after all.
    pub(super) fn not_sent(&mut self, provider: &str, account: &str, owner: &str) {
        if let Some(Phase::Resting {
            room: Some(room), ..
        }) = self.providers.get_mut(provider)
        {
            if room
                .let_through
                .get(account)
                .is_some_and(|(other, _)| other == owner)
            {
                room.let_through.remove(account);
            }
        }
    }
}

/// Whether an account that both know stands differently. An account that only
/// one of them has says nothing.
fn changed(before: &AccountStates, now: &AccountStates) -> bool {
    before
        .iter()
        .any(|(account, state)| now.get(account).is_some_and(|new| new != state))
}
