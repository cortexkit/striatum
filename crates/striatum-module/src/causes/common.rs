//! Facts shared by routing requests and health checks.

use cortexkit_causes::{
    Cause, Causes, StaticCauseDefinition as Definition, StaticValueSpec, Value,
};

use super::{local_cause, merge};

pub(crate) const LOADING_DATA: Definition =
    Definition::new("loading_data", "wait", "Routing is loading its saved data.");
pub(crate) const LOADING_SETTINGS: Definition = Definition::new(
    "loading_settings",
    "wait",
    "Routing is waiting for its initial settings.",
);
pub(crate) const SETTINGS_INVALID: Definition = Definition::new(
    "settings_invalid",
    "settings",
    "The settings failed validation. Correct them using `ck config status` for details.",
)
.with_values(PREVIOUS);
pub(crate) const SETTINGS_NOT_DELIVERED: Definition = Definition::new(
    "settings_not_delivered",
    "connection",
    "The service did not supply the settings. Check `ck config status`.",
)
.with_values(PREVIOUS);
pub(crate) const CATALOG_WITHDRAWN: Definition = Definition::new(
    "catalog_withdrawn",
    "wait",
    "The model list was withdrawn. No new choices are made until a trusted list is available.",
);
pub(crate) const CATALOG_UNREADABLE: Definition = Definition::new(
    "catalog_unreadable",
    "defect",
    "Routing cannot tell whether the model list is valid.",
);
pub(crate) const CATALOG_RELOADING: Definition = Definition::new(
    "catalog_reloading",
    "wait",
    "Routing is loading an updated list of models.",
);
pub(crate) const CATALOG_NOT_CONFIRMED: Definition = Definition::new(
    "catalog_not_confirmed",
    "wait",
    "The Model Catalog has no verified list yet.",
);
pub(crate) const CATALOG_UNREACHABLE: Definition = Definition::new(
    "catalog_unreachable",
    "connection",
    "The Model Catalog did not answer the check. Routing retries.",
);
pub(crate) const LOGINS_LOADING: Definition = Definition::new(
    "logins_loading",
    "wait",
    "The first list of logins has not arrived yet.",
);
pub(crate) const LOGINS_STALE: Definition = Definition::new(
    "logins_stale",
    "connection",
    "The last list of sign-ins and keys is too old to use. Routing keeps trying to get a new one.",
);
pub(crate) const LOGINS_MISSING: Definition = Definition::new(
    "logins_missing",
    "sign_in",
    "No login that routing can use was found. Sign in to a service.",
);
pub(crate) const PRICES_PENDING: Definition = Definition::new(
    "prices_pending",
    "wait",
    "New requests must wait for prices from the Model Catalog.",
);
const KEYS_WITHHELD: Definition = Definition::new(
    "keys_withheld",
    "permission",
    "Routing lacks permission to list this category of keys. Review permissions.",
)
.with_values(&[StaticValueSpec::choice(
    "category",
    &["llm-gateway", "llm-provider", "media-provider"],
)]);

const PREVIOUS: &[StaticValueSpec] = &[StaticValueSpec::choice("previous", &["kept", "none"])];

pub(super) const DEFINITIONS: &[Definition] = &[
    LOADING_DATA,
    LOADING_SETTINGS,
    SETTINGS_INVALID,
    SETTINGS_NOT_DELIVERED,
    CATALOG_WITHDRAWN,
    CATALOG_UNREADABLE,
    CATALOG_RELOADING,
    CATALOG_NOT_CONFIRMED,
    CATALOG_UNREACHABLE,
    LOGINS_LOADING,
    LOGINS_STALE,
    LOGINS_MISSING,
    PRICES_PENDING,
    KEYS_WITHHELD,
];

pub(crate) fn single(definition: &Definition) -> Option<Causes> {
    merge(local_cause(definition, []), None)
}

pub(crate) fn keys_withheld(category: &str) -> Option<Cause> {
    local_cause(&KEYS_WITHHELD, [("category", Value::choice(category))])
}

#[cfg(test)]
#[path = "common_tests.rs"]
pub(crate) mod tests;
