use striatum_core::route_state_store::{RouteStateResult, RouteStateStoreError};
use striatum_store::{AccountPinRow, PinGenerationRow};

use super::{admissions::conversation, AccountCommand, MAINTENANCE_READS};
use std::sync::atomic::Ordering;

impl AccountCommand<'_> {
    /// The allocator can see the current pin but not the other retained pins.
    /// Assign the durable generation at insertion and return it for the caller's
    /// affinity, admission and reply.
    pub(crate) fn insert_new_pin(&mut self, mut row: AccountPinRow) -> RouteStateResult<u64> {
        #[cfg(test)]
        let _writer_entry =
            striatum_store::writer_entry_trace::enter("account_command::insert_new_pin");
        let highest = match self.admission_state() {
            Some(state) => state
                .pin_generations
                .get(&conversation(
                    &row.principal,
                    row.conversation_hash.as_str(),
                    &row.provider,
                ))
                .copied(),
            None => self.sql.highest_pin_generation(
                &row.principal,
                &row.conversation_hash,
                &row.provider,
            )?,
        };
        // The SQL column is signed; never saturate into a retained generation.
        row.pin_generation = highest
            .unwrap_or(0)
            .checked_add(1)
            .filter(|&next| i64::try_from(next).is_ok())
            .ok_or_else(|| RouteStateStoreError::other("account pin generation exhausted"))?;
        self.persist_pin(&row)?;
        Ok(row.pin_generation)
    }

    #[cfg(test)]
    pub(crate) fn insert_pin(&mut self, row: &AccountPinRow) -> RouteStateResult<()> {
        self.persist_pin(row)
    }

    fn persist_pin(&mut self, row: &AccountPinRow) -> RouteStateResult<()> {
        self.sql.insert_pin(row)?;
        if let Some(state) = self.admissions() {
            let key = conversation(
                &row.principal,
                row.conversation_hash.as_str(),
                &row.provider,
            );
            if state
                .pin_generations
                .get(&key)
                .is_none_or(|&old| row.pin_generation > old)
            {
                state.pin_generations.insert(key, row.pin_generation);
            }
        }
        Ok(())
    }

    pub(crate) fn delete_account_pins(
        &mut self,
        before: i64,
        keys: &[String],
    ) -> RouteStateResult<usize> {
        #[cfg(test)]
        let _writer_entry =
            striatum_store::writer_entry_trace::enter("account_command::delete_account_pins");
        let deleted = self.sql.delete_account_pins(before, keys)?;
        self.apply_pruned_pins(deleted)
    }

    #[cfg(test)]
    pub(crate) fn prune_account_pins(
        &mut self,
        before: i64,
        limit: usize,
    ) -> RouteStateResult<usize> {
        let deleted = self.sql.prune_account_pins(before, limit)?;
        self.apply_pruned_pins(deleted)
    }

    fn apply_pruned_pins(&mut self, deleted: Vec<PinGenerationRow>) -> RouteStateResult<usize> {
        let sql = self.sql;
        if let Some(state) = self.admissions() {
            for pin in &deleted {
                let key = conversation(
                    &pin.principal,
                    pin.conversation_hash.as_str(),
                    &pin.provider,
                );
                // Only removal of the highest pin can change the mark. The
                // lookup runs after the full delete, even if it removed several
                // generations of the same conversation.
                if state.pin_generations.get(&key) != Some(&pin.generation) {
                    continue;
                }
                MAINTENANCE_READS.fetch_add(1, Ordering::Relaxed);
                match sql.highest_pin_generation(
                    &pin.principal,
                    &pin.conversation_hash,
                    &pin.provider,
                )? {
                    Some(highest) => state.pin_generations.insert(key, highest),
                    None => state.pin_generations.remove(&key),
                };
            }
        }
        Ok(deleted.len())
    }
}
