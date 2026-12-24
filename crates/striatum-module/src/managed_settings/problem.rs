//! Why routing doesn't use the settings it was offered, in words for the person
//! who can change them. Health, the refusals during the start and the settings
//! page all read it from here, so they give the same reason.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, OnceLock};

use super::WAITING;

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
    pub(crate) fn while_starting(&self) -> String {
        match self {
            Self::Rejected { reason, file } => format!(
                "routing can't use its settings: {reason}. It starts by itself once they are corrected in {file}"
            ),
            // Whoever watches for the plain waiting text still finds it.
            Self::Withheld { reason } => {
                format!("{WAITING}: {reason}. `ck config status` shows more")
            }
        }
    }

    /// For health while routing works with older settings.
    pub(crate) fn while_serving(&self) -> String {
        match self {
            Self::Rejected { reason, file } => format!(
                "routing can't use the changed settings and keeps the last good ones: {reason}. Correct them in {file}"
            ),
            Self::Withheld { reason } => format!(
                "routing keeps its last settings, because the CortexKit service doesn't deliver newer ones: {reason}. `ck config status` shows more"
            ),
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
