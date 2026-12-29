//! Saved resets: ChatGPT and Claude give an account resets that set a used-up
//! limit back once. Usage Limits (`insula`) alone decides about one and uses
//! it. Routing only notices that work would stop, asks, and lets the callers
//! wait for the reading that opens the account again.
//!
//! Everything here is in memory. After a restart routing asks again, and
//! `insula`'s journal prevents a second use.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, OnceLock};

use serde_json::{json, Value};

mod client;
mod progress;

pub(crate) use client::run;
pub(crate) use progress::{AccountStates, Candidate, Help};

use progress::{Answer, Progress, Step};

#[cfg(test)]
#[path = "saved_resets/client_tests.rs"]
mod client_tests;
#[cfg(test)]
#[path = "saved_resets/progress_tests.rs"]
mod progress_tests;

/// How long a caller waits before it asks routing again.
pub(crate) const RETRY_MS: i64 = 5_000;

/// The value of `waiting_for` in the answers that tell a caller to wait.
pub(crate) const WAITING_FOR: &str = "saved_reset";

/// The providers that give saved resets, in `insula`'s names.
pub(crate) const PROVIDERS: [&str; 2] = ["claude", "codex"];

/// One `usage.request_saved_reset`, with `insula`'s own provider names.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Question {
    pub provider: String,
    pub credential_refs: Vec<String>,
    pub model_window_ids: Vec<String>,
}

impl Question {
    /// The most ids that `insula` accepts in one question.
    const MAX_CREDENTIALS: usize = 64;
    const MAX_MODEL_WINDOWS: usize = 16;

    /// Cuts both lists to what `insula` accepts. This happens here and not when
    /// the question is sent, because its answer counts for exactly the logins
    /// that it named.
    pub(crate) fn new(
        provider: String,
        mut credential_refs: Vec<String>,
        mut model_window_ids: Vec<String>,
    ) -> Self {
        credential_refs.truncate(Self::MAX_CREDENTIALS);
        model_window_ids.truncate(Self::MAX_MODEL_WINDOWS);
        Self {
            provider,
            credential_refs,
            model_window_ids,
        }
    }

    pub(crate) fn body(&self) -> Value {
        let mut params = json!({
            "provider": self.provider,
            "credential_refs": self.credential_refs,
        });
        if !self.model_window_ids.is_empty() {
            params["model_window_ids"] = json!(self.model_window_ids);
        }
        json!({"method": "usage.request_saved_reset", "params": params})
    }
}

/// A question on its way to `insula`. The number tells its answer apart from
/// the answer to an earlier question about the same provider.
#[derive(Debug)]
pub(crate) struct Asked {
    pub number: u64,
    pub question: Question,
}

/// What routing knows about saved resets, shared by every copy of the account
/// readings, so an answer counts at once everywhere.
#[derive(Debug, Default)]
pub(crate) struct SavedResets {
    /// Per provider of [`PROVIDERS`]: `savedResetUse` is `when_work_stops`.
    /// Atomics, because every price reads them.
    when_work_stops: [AtomicBool; PROVIDERS.len()],
    progress: Mutex<Progress>,
    asker: OnceLock<tokio::sync::mpsc::UnboundedSender<Asked>>,
}

impl SavedResets {
    pub(crate) fn snapshot(&self) -> SavedResetSnapshot {
        SavedResetSnapshot {
            providers: PROVIDERS
                .iter()
                .copied()
                .filter(|provider| self.used_when_work_stops(provider))
                .collect(),
            progress: self.asker.get().map(|_| self.progress().clone()),
        }
    }
    fn progress(&self) -> std::sync::MutexGuard<'_, Progress> {
        self.progress
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Where questions go. Without a receiver, routing never asks.
    pub(crate) fn asker(&self) -> Option<tokio::sync::mpsc::UnboundedReceiver<Asked>> {
        let (sender, receiver) = tokio::sync::mpsc::unbounded_channel();
        self.asker.set(sender).ok().map(|()| receiver)
    }

    /// Take over `savedResetUse` of a full `usage.get` answer. A provider that
    /// it doesn't name, or a value that this version doesn't know, means that
    /// a person uses the resets by hand.
    pub(crate) fn observe_usage(&self, envelope: &Value) {
        for (provider, flag) in PROVIDERS.iter().zip(&self.when_work_stops) {
            let on = envelope["savedResetUse"][provider] == "when_work_stops";
            flag.store(on, Ordering::Relaxed);
        }
    }

    /// Whether a saved reset of `provider` (`insula`'s name) is used by itself
    /// when work would stop.
    pub(crate) fn used_when_work_stops(&self, provider: &str) -> bool {
        PROVIDERS
            .iter()
            .zip(&self.when_work_stops)
            .any(|(name, flag)| *name == provider && flag.load(Ordering::Relaxed))
    }

    /// The cheap check before anything else about saved resets.
    pub(crate) fn can_help(&self) -> bool {
        self.when_work_stops
            .iter()
            .any(|flag| flag.load(Ordering::Relaxed))
    }

    /// The request `owner` (`None` for a selection) would stop, and only limits of `candidates` are in
    /// the way. Returns what it does instead, or `None` when it gets its
    /// refusal. Asks at most one question, about the first candidate that
    /// neither waits already nor rests after an answer.
    pub(crate) fn help(
        &self,
        candidates: &[Candidate],
        owner: Option<&str>,
        now_ms: i64,
    ) -> Option<Help> {
        let asker = self.asker.get()?;
        let mut progress = self.progress();
        for candidate in candidates {
            let provider = &candidate.question.provider;
            if !self.used_when_work_stops(provider) {
                continue;
            }
            match progress.step(candidate, now_ms) {
                Step::Refuse => {
                    if let Some(help) = progress.let_through(candidate, owner, now_ms) {
                        return Some(help);
                    }
                }
                Step::Wait(wait) => return Some(Help::Wait(wait)),
                Step::Ask { wait, asked } => {
                    crate::info_operator(format!(
                        "[striatum] every account that work may use is at a confirmed limit of {provider}; asking Usage Limits to use a saved reset"
                    ));
                    let number = asked.number;
                    if asker.send(asked).is_err() {
                        progress.answered(provider, number, &Answer::Lost, now_ms);
                    }
                    return Some(Help::Wait(wait));
                }
            }
        }
        None
    }

    /// The request `owner`, let through to `account`, got no account after all.
    pub(crate) fn not_sent(&self, provider: &str, account: &str, owner: &str) {
        self.progress().not_sent(provider, account, owner);
    }

    fn answered(&self, provider: &str, number: u64, answer: &Answer, now_ms: i64) {
        crate::info_operator(format!(
            "[striatum] Usage Limits about a saved reset of {provider}: {}",
            answer.describe()
        ));
        if matches!(answer, Answer::None { reason, .. } if reason == "switched_off") {
            for (name, flag) in PROVIDERS.iter().zip(&self.when_work_stops) {
                if *name == provider {
                    flag.store(false, Ordering::Relaxed);
                }
            }
        }
        self.progress().answered(provider, number, answer, now_ms);
    }

    /// The connection that carried `asked` broke.
    #[cfg(test)]
    pub(crate) fn lost_for_test(&self, asked: &Asked, now_ms: i64) {
        self.answered(
            &asked.question.provider,
            asked.number,
            &Answer::Lost,
            now_ms,
        );
    }

    /// Answer a question as `insula` would.
    #[cfg(test)]
    pub(crate) fn answer_for_test(&self, asked: &Asked, reply: &Value, now_ms: i64) {
        self.answered(
            &asked.question.provider,
            asked.number,
            &Answer::decode(reply),
            now_ms,
        );
    }
}

pub(crate) struct SavedResetSnapshot {
    providers: std::collections::BTreeSet<&'static str>,
    progress: Option<Progress>,
}

impl SavedResetSnapshot {
    pub(crate) fn used_when_work_stops(&self, provider: &str) -> bool {
        self.providers.contains(provider)
    }

    pub(crate) fn can_help(&self) -> bool {
        !self.providers.is_empty()
    }

    pub(crate) fn wait(&self, candidates: &[Candidate], now: i64) -> Option<Help> {
        let progress = self.progress.as_ref()?;
        for candidate in candidates {
            match progress.observe(candidate, now) {
                progress::Observed::Pass => {}
                progress::Observed::Help(help) => return Some(help),
                progress::Observed::NeedsReset => return None,
            }
        }
        None
    }
}
