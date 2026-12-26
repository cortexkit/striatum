//! What routing's health report says: notes for operators, and one sentence for
//! the person who uses CortexKit about the most important problem.
//!
//! Only a [`Concern`] makes routing degraded, and it can't be made without its
//! sentence. The place that finds a problem words both, because it alone knows
//! what the problem means for a person.

use serde_json::Value;
use subc_protocol::session::{HealthReport, HealthStatus};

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
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Concern {
    pub(crate) area: Area,
    /// For operators. It may name ids, ages and errors.
    pub(crate) note: String,
    /// What the problem means for a person and what to do, if anything. The
    /// CortexKit service drops a sentence that breaks the rules of
    /// [`HealthReport::summary`], so this is fixed text that tests can check:
    /// an error quoted in it could break them.
    pub(crate) summary: &'static str,
}

#[derive(Debug, Default)]
pub(crate) struct Health {
    notes: Vec<String>,
    worst: Option<(Area, &'static str)>,
}

impl Health {
    /// Tell operators something that is no problem.
    pub(crate) fn note(&mut self, note: &str) {
        self.notes.push(note.into());
    }

    pub(crate) fn add(&mut self, concern: Concern) {
        if self.worst.is_none_or(|(area, _)| concern.area < area) {
            self.worst = Some((concern.area, concern.summary));
        }
        self.notes.push(concern.note);
    }

    pub(crate) fn report(self, metrics: Value) -> HealthReport {
        let (status, summary) = match self.worst {
            Some((_, summary)) => (HealthStatus::Degraded, Some(summary.into())),
            None => (HealthStatus::Ok, None),
        };
        HealthReport {
            status,
            detail: (!self.notes.is_empty()).then(|| self.notes.join("; ")),
            metrics: Some(metrics),
            summary,
        }
    }
}

#[cfg(test)]
#[path = "health_report_tests.rs"]
pub(crate) mod tests;
