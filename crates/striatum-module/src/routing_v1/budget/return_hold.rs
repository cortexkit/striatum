use super::{BudgetHold, Key, VerdictRequest};
use striatum_store::SqliteRouteStateStore;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) enum Exposure {
    #[default]
    MayHaveBeenSent,
    NeverSent,
}

impl Exposure {
    pub(super) fn placement(
        request: &VerdictRequest,
        original: &Key,
        new_admission: bool,
        fresh_or_proven_repeat: bool,
    ) -> Self {
        // A strict placement under the admission's own id can only reach the
        // runner in a committed admission. That answer would replay before
        // routing asked for a verdict. A plain question can also reoffer a
        // hold from a different operation under the same wire id.
        if new_admission
            && fresh_or_proven_repeat
            && request.strict_placement == Some(true)
            && request.hold_id.is_none()
            && request.request_id == original.1
        {
            Self::NeverSent
        } else {
            Self::MayHaveBeenSent
        }
    }
}

#[derive(Clone, Debug)]
pub(super) struct ReturnHold {
    pub(super) hold: BudgetHold,
    pub(super) exposure: Exposure,
}

impl ReturnHold {
    pub(super) fn new(hold: BudgetHold, exposure: Exposure) -> Self {
        Self { hold, exposure }
    }

    pub(super) fn checked(mut self, store: &SqliteRouteStateStore, original: &Key) -> Self {
        // Admission ids are unique across runners in practice, but the Tracker
        // sees a bare id while routing also scopes it by principal. Treat any
        // visible admission under the same id as evidence against the proof.
        if self.exposure == Exposure::NeverSent
            && !crate::account_state::captured_snapshot(store).is_ok_and(|state| {
                let id = &original.1;
                !state
                    .admissions
                    .open
                    .iter()
                    .any(|((_, open), _)| open == id)
                    && !state
                        .admissions
                        .latest
                        .iter()
                        .any(|(_, row)| &row.admission_id == id)
            })
        {
            self.exposure = Exposure::MayHaveBeenSent;
        }
        self
    }
}
