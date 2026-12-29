use std::borrow::Cow;

use striatum_core::route_state_store::RouteStateResult;
use striatum_store::{
    AccountTx, ApprovalIssuer, ApprovalIssuerKey, RecoveredRunHold, ReleaseExclusion,
    SpendingRecords,
};

use super::AccountCommand;

// Verdict and cleanup commands use the batch's working rows rather than
// the published snapshot, so queue order decides what each command sees.
#[allow(dead_code)]
impl AccountCommand<'_> {
    pub(crate) fn spending_records(&self) -> RouteStateResult<Cow<'_, SpendingRecords>> {
        match self.state.as_ref() {
            Some(state) => Ok(Cow::Borrowed(&state.spending_records)),
            None => self.sql.load_spending_records().map(Cow::Owned),
        }
    }

    pub(crate) fn exclude_release(&mut self, row: &ReleaseExclusion) -> RouteStateResult<bool> {
        self.with_spending_records(|records, tx| records.exclude_release(tx, row))
    }

    pub(crate) fn save_approval_issuer(&mut self, row: &ApprovalIssuer) -> RouteStateResult<bool> {
        self.with_spending_records(|records, tx| records.save_approval_issuer(tx, row))
    }

    pub(crate) fn resolve_approval_issuer(
        &mut self,
        key: &ApprovalIssuerKey,
        retain_for_replay: bool,
    ) -> RouteStateResult<bool> {
        self.with_spending_records(|records, tx| {
            records.resolve_approval_issuer(tx, key, retain_for_replay)
        })
    }

    pub(crate) fn insert_recovered_run_hold(
        &mut self,
        row: &RecoveredRunHold,
    ) -> RouteStateResult<bool> {
        self.with_spending_records(|records, tx| records.insert_recovered_run_hold(tx, row))
    }

    pub(crate) fn replace_recovered_run_hold(
        &mut self,
        expected: &RecoveredRunHold,
        hold_id: Option<String>,
        inherited: bool,
    ) -> RouteStateResult<bool> {
        self.with_spending_records(|records, tx| {
            records.replace_recovered_run_hold(tx, expected, hold_id, inherited)
        })
    }

    fn with_spending_records<T>(
        &mut self,
        apply: impl FnOnce(&mut SpendingRecords, &AccountTx<'_>) -> RouteStateResult<T>,
    ) -> RouteStateResult<T> {
        match self.state.as_mut() {
            Some(state) => apply(&mut state.spending_records, self.sql),
            None => apply(&mut self.sql.load_spending_records()?, self.sql),
        }
    }
}
