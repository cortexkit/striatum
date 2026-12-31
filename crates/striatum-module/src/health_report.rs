//! What routing's health report says: notes for operators, and one sentence for
//! the person who uses CortexKit about the most important problem.
//!
//! Only a [`Concern`] makes routing degraded, and it can't be made without its
//! sentence. The place that finds a problem words both, because it alone knows
//! what the problem means for a person.

use cortexkit_causes::Cause;
use serde_json::Value;
use std::time::Duration;
use subc_protocol::session::{HealthAnswer, HealthReport, HealthStatus};

/// What a concern is about, the most important first: a person hears only about
/// the first, and the later ones often follow from it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Area {
    Storage,
    Settings,
    Start,
    ModelList,
    Logins,
    Prices,
    Usage,
}

/// A problem that makes routing degraded.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Concern {
    pub(crate) area: Area,
    /// For operators. It may name ids, ages and errors.
    pub(crate) note: String,
    /// What the problem means for a person and what to do, if anything. The
    /// CortexKit service drops a sentence that breaks the rules of
    /// [`HealthReport::summary`], so this is fixed text that tests can check:
    /// an error quoted in it could break them.
    pub(crate) summary: &'static str,
    pub(crate) cause: Option<Cause>,
}

#[derive(Debug, Default)]
pub(crate) struct Health {
    notes: Vec<String>,
    concerns: Vec<(Area, &'static str, Option<Cause>)>,
    failing: bool,
}

impl Health {
    /// Tell operators something that is no problem.
    pub(crate) fn note(&mut self, note: &str) {
        self.notes.push(note.into());
    }

    pub(crate) fn add(&mut self, concern: Concern) {
        self.add_with_additional_causes(concern, []);
    }

    pub(crate) fn add_pending(&mut self, concern: Concern, elapsed: Duration) {
        if elapsed < Duration::from_secs(60) {
            self.note(&concern.note);
        } else {
            self.add(concern);
        }
    }

    pub(crate) fn fail(&mut self, concern: Concern) {
        self.add(concern);
        self.failing = true;
    }

    pub(crate) fn add_with_additional_causes(
        &mut self,
        concern: Concern,
        additional: impl IntoIterator<Item = Option<Cause>>,
    ) {
        let Concern {
            area,
            note,
            summary,
            cause,
        } = concern;
        self.notes.push(note);
        // All causes of one concern share its priority without repeating its note.
        self.concerns.extend(
            std::iter::once(cause)
                .chain(additional)
                .map(|cause| (area, summary, cause)),
        );
    }

    pub(crate) fn report(mut self, metrics: Value) -> HealthAnswer {
        // Notes keep insertion order; the summary and causes use priority order.
        self.concerns.sort_by_key(|(area, _, _)| *area);
        let (status, summary) = match self.concerns.first() {
            Some((_, summary, _)) if self.failing => {
                (HealthStatus::Failing, Some((*summary).into()))
            }
            Some((_, summary, _)) => (HealthStatus::Degraded, Some((*summary).into())),
            None => (HealthStatus::Ok, None),
        };
        let report = HealthReport {
            status,
            detail: (!self.notes.is_empty()).then(|| self.notes.join("; ")),
            metrics: Some(metrics),
            summary,
        };
        let causes =
            crate::causes::health::complete(self.concerns.into_iter().map(|(_, _, cause)| cause));
        HealthAnswer::new(report).with_causes(causes)
    }
}

#[cfg(test)]
#[path = "health_report_tests.rs"]
pub(crate) mod tests;
