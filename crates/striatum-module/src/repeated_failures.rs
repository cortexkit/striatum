//! Keep a lasting failure from filling the log.
//!
//! A background loop tries again every few seconds. On a full or broken disk it
//! fails every time for the same reason, and one line for each attempt would
//! bury every other line of the log. A loop logs a failure when it is new, and
//! says so once when the job works again.

use std::collections::HashMap;
use std::fmt::Display;
use std::sync::{Arc, Mutex};

/// Some errors contain a number that changes with every attempt. After this
/// many different ones, a job stays quiet until it has worked again.
const DIFFERENT_ERRORS: usize = 8;

/// What the jobs of one loop have logged since they last worked. Clones share
/// it.
#[derive(Clone, Default)]
pub(crate) struct RepeatedFailures(Arc<Mutex<HashMap<&'static str, Vec<String>>>>);

impl RepeatedFailures {
    /// Whether to log this failure of `job`.
    pub(crate) fn is_new(&self, job: &'static str, error: &impl Display) -> bool {
        let error = error.to_string();
        let mut jobs = self.0.lock().unwrap_or_else(|p| p.into_inner());
        let logged = jobs.entry(job).or_default();
        if logged.contains(&error) || logged.len() >= DIFFERENT_ERRORS {
            return false;
        }
        logged.push(error);
        true
    }

    /// `job` worked. Call this only after all of it succeeded: a job that fails
    /// halfway each time would otherwise count as working in between.
    pub(crate) fn worked(&self, job: &'static str) {
        let failed_before = {
            let mut jobs = self.0.lock().unwrap_or_else(|p| p.into_inner());
            jobs.remove(job).is_some()
        };
        if failed_before {
            crate::info_operator(format!("[striatum] {job} works again"));
        }
    }
}

#[cfg(test)]
#[path = "repeated_failures_tests.rs"]
pub(crate) mod tests;
