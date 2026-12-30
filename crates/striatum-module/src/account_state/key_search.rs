use striatum_core::route_state_store::{RouteStateResult, RouteStateStoreError};
use striatum_store::{
    AccountAdmissionRow, KeySearchChange, KeySearchLoad, KeySearchWrite, SearchRevision,
    SpendingRunKey,
};

use super::AccountCommand;

impl AccountCommand<'_> {
    // The writer is ready to persist these changes before any admission path
    // is enabled to search keys.
    #[allow(dead_code)]
    pub(crate) fn write_key_search(
        &mut self,
        key: &SpendingRunKey,
        allocator_key: Option<&SpendingRunKey>,
        change: &KeySearchChange,
        now_ms: i64,
    ) -> RouteStateResult<KeySearchWrite> {
        #[cfg(test)]
        let _writer_entry =
            striatum_store::writer_entry_trace::enter("account_command::write_key_search");
        if let Some(approval) = change.pending_approval() {
            if self.card_resolved(&(&approval.key).into())? {
                return Err(RouteStateStoreError::other(
                    "spending card already resolved",
                ));
            }
        }
        let safe_close;
        let change = if let KeySearchChange::Close {
            expected,
            hold_id: Some(id),
            ..
        } = change
        {
            let in_use = matches!(self.spending_records()?.key_search(key),
                Some(KeySearchLoad::OutstandingOrClosed(entry))
                    if self.hold_in_use(&key.0, &entry.record.issuer, id));
            if in_use {
                safe_close = KeySearchChange::Close {
                    expected: *expected,
                    hold_id: None,
                    hold_expires_at_ms: None,
                };
                &safe_close
            } else {
                change
            }
        } else {
            change
        };
        self.with_spending_records(|records, tx| {
            records.write_key_search(tx, key, allocator_key, change, now_ms)
        })
    }

    pub(crate) fn prune_key_searches(
        &mut self,
        before: i64,
        limit: usize,
    ) -> RouteStateResult<usize> {
        #[cfg(test)]
        let _writer_entry =
            striatum_store::writer_entry_trace::enter("account_command::prune_key_searches");
        self.with_spending_records(|records, tx| records.prune_key_searches(tx, before, limit))
    }

    /// Only a grant for the exact question may consume its record. Both
    /// operations run under the admission writer's savepoint.
    #[allow(dead_code)]
    pub(crate) fn insert_key_search_grant(
        &mut self,
        row: &AccountAdmissionRow,
        expected: SearchRevision,
        free: bool,
    ) -> RouteStateResult<()> {
        #[cfg(test)]
        let _writer_entry =
            striatum_store::writer_entry_trace::enter("account_command::insert_key_search_grant");
        let key = crate::routing_v1::accounts::recorded_admission_key((
            row.principal.clone(),
            row.admission_id.clone(),
        ))
        .ok_or_else(|| RouteStateStoreError::other("invalid spending key search identity"))?;
        self.with_spending_records(|records, tx| {
            if free {
                // The paid question was settled before the free placement was
                // tried. Still require the same revision and no open card.
                records.write_key_search(
                    tx,
                    &key,
                    None,
                    &KeySearchChange::Delete { expected },
                    row.committed_at,
                )?;
                Ok(())
            } else {
                records.remove_key_search_for_grant(tx, &key, expected, &row.credential_id)
            }
        })?;
        self.insert_admission(row)
    }
}
