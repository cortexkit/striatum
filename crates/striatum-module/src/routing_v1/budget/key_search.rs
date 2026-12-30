use std::sync::Arc;

use cortexkit_role_budget::{decode_verdict_ask, VerdictAsk};
use striatum_core::route_state_store::{RouteStateResult, RouteStateStoreError};
use striatum_store::{
    AccountCommandKind, KeySearchChange, KeySearchEntry, KeySearchLoad, KeySearchQuestion,
    KeySearchWrite, SpendingRunKey, SqliteRouteStateStore,
};
use tokio::sync::OwnedMutexGuard;

use super::{record_writer, AccountUnservableReason, AdmissionError, Refusal};

/// Capture the transport's final priced or unpriced body, not the proposal
/// used to build it. The opaque token supplied to resume a spending wait is
/// carried separately; only its presence belongs in the search record.
#[allow(dead_code)]
pub(super) fn capture(
    ask: &VerdictAsk,
    carried_choice: bool,
) -> RouteStateResult<KeySearchQuestion> {
    let body = match ask {
        VerdictAsk::Priced(body) => serde_json::to_value(body),
        VerdictAsk::Unpriced(body) => serde_json::to_value(body),
        _ => {
            return Err(RouteStateStoreError::other(
                "unsupported spending question form",
            ))
        }
    }
    .map_err(|error| RouteStateStoreError::other(error.to_string()))?;
    Ok(KeySearchQuestion {
        body: serde_json::from_value(body)
            .map_err(|error| RouteStateStoreError::other(error.to_string()))?,
        carried_choice,
    })
}

#[allow(dead_code)]
pub(super) fn restore(question: &KeySearchQuestion) -> RouteStateResult<VerdictAsk> {
    let params = serde_json::to_value(&question.body)
        .map_err(|error| RouteStateStoreError::other(error.to_string()))?;
    decode_verdict_ask(&params).map_err(|error| RouteStateStoreError::other(error.to_string()))
}

#[allow(dead_code)]
pub(super) fn read(
    store: &SqliteRouteStateStore,
    key: &SpendingRunKey,
) -> Result<Option<KeySearchEntry>, AdmissionError> {
    let records = crate::account_state::published_spending_records(store)
        .ok_or_else(|| RouteStateStoreError::other("account writer is not initialized"))?;
    match records.key_search(key) {
        Some(KeySearchLoad::OutstandingOrClosed(entry)) => Ok(Some(entry.clone())),
        Some(KeySearchLoad::Unreadable) => {
            Err(AdmissionError::Refusal(Refusal::account_unservable(
                AccountUnservableReason::StoredStateInvalid,
                vec![],
                vec![],
            )))
        }
        None => Ok(None),
    }
}

/// Do not send a question until its write has committed. Even if the task
/// waiting on the writer is cancelled, the writer keeps the admission turn.
#[allow(dead_code)]
pub(super) async fn write(
    store: &SqliteRouteStateStore,
    turn: &Arc<OwnedMutexGuard<()>>,
    key: SpendingRunKey,
    change: KeySearchChange,
    now_ms: i64,
) -> RouteStateResult<KeySearchWrite> {
    let allocator_key = if matches!(&change, KeySearchChange::Create(_)) {
        let (principal, admission_id) = super::super::accounts::allocator_admission_identity(
            &key.0, &key.1,
        )
        .ok_or_else(|| RouteStateStoreError::other("invalid spending key search identity"))?;
        Some((principal.into_owned(), admission_id.into_owned()))
    } else {
        None
    };
    record_writer::queue(
        store,
        AccountCommandKind::Admit,
        turn,
        move |tx| tx.write_key_search(&key, allocator_key.as_ref(), &change, now_ms),
        |_| {},
    )?
    .await
    .map_err(|error| RouteStateStoreError::other(error.to_string()))?
}
