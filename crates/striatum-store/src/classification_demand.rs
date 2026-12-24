//! How the ledger keeps the difficulty of a classification request.
//!
//! Small decision models answer these requests. Their decisions used to be
//! recorded with difficulty 0, whatever the caller asked for, and such rows
//! stay in the ledger for as long as it is kept. Every decision that holds the
//! real difficulty therefore also has the member [`QUESTIONS`], also when the
//! request named no number: a row without it says nothing about its
//! difficulty. The writer and the reader of that rule are both here, so that
//! the member isn't dropped because it looks optional.

/// The task that decision models answer. Names below it, such as
/// `broca.classifier.mail`, are classification tasks as well.
const CLASSIFICATION_TASK: &str = "broca.classifier";

const QUESTIONS: &str = "questions";

/// Whether decision models answer this task.
pub fn is_classification(consumer: &str) -> bool {
    consumer
        .strip_prefix(CLASSIFICATION_TASK)
        .is_some_and(|rest| rest.is_empty() || rest.starts_with('.'))
}

/// Complete the recorded requirements of a classification request, which hold
/// the difficulty its caller asked for. Without a number of questions the
/// member is `null`, never absent.
pub fn mark_asked_difficulty(requirements: &mut serde_json::Value, questions: Option<u64>) {
    requirements[QUESTIONS] = questions.into();
}

/// SQL for whether a row has the member that [`mark_asked_difficulty`] writes.
/// `json_type` answers the text `null` for a member that is `null`, and NULL
/// for one that is absent.
macro_rules! has_asked_difficulty {
    () => {
        "CASE WHEN json_valid(requirements_json) \
              THEN json_type(requirements_json, '$.questions') IS NOT NULL ELSE 0 END"
    };
}
pub(crate) use has_asked_difficulty;

/// Whether the recorded difficulty of a row is the one its caller asked for.
pub(crate) fn difficulty_is_real(consumer: &str, has_asked_difficulty: bool) -> bool {
    has_asked_difficulty || !is_classification(consumer)
}
