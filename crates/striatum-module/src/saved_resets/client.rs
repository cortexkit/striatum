//! The question on its way to `insula`: a connection of its own, away from the
//! quota feed, because the answer can take 45 seconds.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use serde_json::Value;

use super::{Answer, Asked, Question, SavedResets};
use crate::quota_consumer::{QuotaConsumer, QuotaConsumerError};

/// `insula` answers after 45 seconds at the latest.
pub(crate) const ANSWER_LIMIT: Duration = Duration::from_secs(50);

/// Send every question in a task of its own, so a slow answer about one
/// provider doesn't hold up another. Ends when `resets` is gone.
pub(crate) async fn run(
    resets: Arc<SavedResets>,
    mut questions: tokio::sync::mpsc::UnboundedReceiver<Asked>,
    connection_file: PathBuf,
) {
    // Dropped with this task at shutdown, which ends the open questions.
    let mut open = tokio::task::JoinSet::new();
    loop {
        tokio::select! {
            asked = questions.recv() => {
                let Some(asked) = asked else { return };
                let (resets, connection_file) = (Arc::clone(&resets), connection_file.clone());
                open.spawn(async move {
                    let answer = ask(&connection_file, &asked.question).await;
                    resets.answered(
                        &asked.question.provider,
                        asked.number,
                        &answer,
                        crate::now_ms() as i64,
                    );
                });
            }
            Some(_) = open.join_next(), if !open.is_empty() => {}
        }
    }
}

pub(super) async fn ask(connection_file: &Path, question: &Question) -> Answer {
    let reply = tokio::time::timeout(ANSWER_LIMIT, async {
        let mut insula = QuotaConsumer::connect(connection_file).await?;
        insula
            .operation_body_within(question.body(), ANSWER_LIMIT)
            .await
    })
    .await;
    match reply {
        Ok(reply) => answer(reply),
        Err(_) => Answer::Lost,
    }
}

/// Only a refusal that `insula` itself sent is an answer. Every failure on the
/// way leaves open whether a reset was used.
pub(super) fn answer(reply: Result<Vec<u8>, QuotaConsumerError>) -> Answer {
    match reply {
        Ok(body) => Answer::decode(&serde_json::from_slice(&body).unwrap_or(Value::Null)),
        Err(QuotaConsumerError::Refused { .. }) => Answer::decode(&Value::Null),
        Err(_) => Answer::Lost,
    }
}
