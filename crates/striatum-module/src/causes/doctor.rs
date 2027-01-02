//! Doctor and live diagnostic findings owned by routing.

use cortexkit_causes::{StaticCauseDefinition as Definition, StaticValueSpec};

pub(crate) const SETTINGS_UNREADABLE: Definition = Definition::new(
    "settings_unreadable",
    "disk",
    "The settings file could not be read. Check its location and whether it can be opened.",
);
pub(crate) const SETTINGS_CHECK_FAILED: Definition = Definition::new(
    "settings_check_failed",
    "settings",
    "A setting did not pass validation. Run `ck config status` for details.",
);
pub(crate) const UNRELATED_JOURNAL: Definition = Definition::new(
    "unrelated_journal",
    "disk",
    "An unrelated journal prevented the check. Routing sets it aside automatically at startup.",
)
.with_values(&[StaticValueSpec::choice("file", &["store", "history"])]);
pub(crate) const HISTORY_ACCESS: Definition = Definition::new(
    "history_access",
    "disk",
    "The history file could not be read, preventing startup. Check that the file and its folder are accessible.",
);
pub(crate) const HISTORY_REPAIR_PENDING: Definition = Definition::new(
    "history_repair_pending",
    "disk",
    "Routing starts with empty history on the next start. No manual repair is needed.",
);
pub(crate) const HISTORY_CHECK_DUE: Definition = Definition::new(
    "history_check_due",
    "disk",
    "Routing is scheduled to check its history file at the next start.",
);
pub(crate) const HISTORY_COPY_FOUND: Definition = Definition::new(
    "history_copy_found",
    "disk",
    "A separate history file was found. This does not confirm that a new history is in use.",
);
pub(crate) const LOGIN_WITHOUT_PROVIDER: Definition = Definition::new(
    "login_without_provider",
    "sign_in",
    "A key or sign-in names no provider, so routing offers no models from it.",
);

pub(super) const DEFINITIONS: &[Definition] = &[
    SETTINGS_UNREADABLE,
    SETTINGS_CHECK_FAILED,
    UNRELATED_JOURNAL,
    HISTORY_ACCESS,
    HISTORY_REPAIR_PENDING,
    HISTORY_CHECK_DUE,
    HISTORY_COPY_FOUND,
    LOGIN_WITHOUT_PROVIDER,
];
