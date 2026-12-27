//! Why routing doesn't use the settings it was offered, in words for the person
//! who can change them. Health, the refusals during the start and the settings
//! page all read it from here, so they give the same reason.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, OnceLock};

use super::WAITING;
use crate::health_report::{Area, Concern};

/// Asking again sooner can't help: a person has to change something first.
pub(crate) const RETRY_AFTER_S: u64 = 5;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Problem {
    /// Routing can't work with a value.
    Rejected { reason: String, file: String },
    /// The service refuses to hand out settings, and says why.
    Withheld { reason: String },
}

fn problems() -> &'static Mutex<HashMap<PathBuf, Problem>> {
    static PROBLEMS: OnceLock<Mutex<HashMap<PathBuf, Problem>>> = OnceLock::new();
    PROBLEMS.get_or_init(Default::default)
}

/// The problem with the settings kept for the file at `path`.
pub(crate) fn problem(path: &Path) -> Option<Problem> {
    problems().lock().unwrap().get(path).cloned()
}

/// Remember a problem, or forget it once settings apply.
pub(crate) fn set_problem(path: &Path, problem: Option<Problem>) {
    let mut problems = problems().lock().unwrap();
    match problem {
        Some(problem) => problems.insert(path.into(), problem),
        None => problems.remove(path),
    };
}

/// Make a parser's message fit what a person sees in the settings file.
fn readable(reason: &str) -> String {
    // The parser reads the merged settings on one line, so its position is
    // nowhere in the file.
    let mut reason = reason;
    if let Some((text, position)) = reason.rsplit_once(" at line ") {
        if position
            .split(" column ")
            .all(|number| !number.is_empty() && number.bytes().all(|b| b.is_ascii_digit()))
        {
            reason = text;
        }
    }
    // Some checks name a setting by its place in an older file format.
    reason.replace("model_routing.", "")
}

impl Problem {
    pub(crate) fn typed_cause(&self, has_previous: bool) -> Option<cortexkit_causes::Cause> {
        use crate::causes::{common, local_cause};
        let definition = match self {
            Self::Rejected { .. } => &common::SETTINGS_INVALID,
            Self::Withheld { .. } => &common::SETTINGS_NOT_DELIVERED,
        };
        let previous = if has_previous { "kept" } else { "none" };
        local_cause(
            definition,
            [("previous", cortexkit_causes::Value::choice(previous))],
        )
    }

    pub(crate) fn rejected(path: &Path, reasons: &[String]) -> Self {
        // The sentence around the reason names the file already.
        let named = format!("invalid config in {}: ", path.display());
        let reasons: Vec<_> = reasons
            .iter()
            .map(|reason| readable(reason.strip_prefix(&named).unwrap_or(reason)))
            .collect();
        Self::Rejected {
            reason: reasons.join("; "),
            file: path
                .file_name()
                .unwrap_or_default()
                .to_string_lossy()
                .into_owned(),
        }
    }

    /// For health while routing waits for its first settings.
    pub(crate) fn while_starting(&self) -> Concern {
        let (note, summary) = match self {
            Self::Rejected { reason, file } => (
                format!(
                    "routing can't use its settings: {reason}. It starts by itself once they are corrected in {file}"
                ),
                "AI Model Routing can't use its settings and starts by itself once they're corrected; to see what to correct, run `ck config status`.",
            ),
            // Whoever watches for the plain waiting text still finds it.
            Self::Withheld { reason } => (
                format!("{WAITING}: {reason}. `ck config status` shows more"),
                "AI Model Routing can't start yet because the CortexKit service doesn't give it its settings; to see why, run `ck config status`.",
            ),
        };
        Concern {
            area: Area::Settings,
            note,
            summary,
            cause: self.typed_cause(false),
        }
    }

    /// For health while routing works with older settings.
    pub(crate) fn while_serving(&self) -> Concern {
        let (note, summary) = match self {
            Self::Rejected { reason, file } => (
                format!(
                    "routing can't use the changed settings and keeps the last good ones: {reason}. Correct them in {file}"
                ),
                "AI Model Routing can't use your changed settings and keeps working with the last good ones; to see what to correct, run `ck config status`.",
            ),
            Self::Withheld { reason } => (
                format!(
                    "routing keeps its last settings, because the CortexKit service doesn't deliver newer ones: {reason}. `ck config status` shows more"
                ),
                "AI Model Routing keeps working with the settings it has because the CortexKit service doesn't give it newer ones; to see why, run `ck config status`.",
            ),
        };
        Concern {
            area: Area::Settings,
            note,
            summary,
            cause: self.typed_cause(true),
        }
    }

    /// For a caller whose request can't be answered yet.
    pub(crate) fn refusal(&self) -> String {
        match self {
            Self::Rejected { reason, file } => format!(
                "Routing can't use its settings: {reason}. It starts by itself once they are corrected in {file}."
            ),
            Self::Withheld { reason } => format!(
                "Routing is waiting for its settings: {reason}. `ck config status` shows more."
            ),
        }
    }
}

#[cfg(test)]
#[path = "problem_tests.rs"]
mod tests;
