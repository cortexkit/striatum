//! Writer statements shared with the query-plan regressions. Keeping the actual
//! statements here lets tests inspect the writers' keys, not copied test SQL.

pub(crate) fn rebind_claim_owner_sql() -> String {
    format!(
        "UPDATE block SET claim_owner=?2 WHERE {} AND claim_owner=?1 AND is_origin=1 AND managed=1",
        super::HELD_SQL
    )
}

#[cfg(any(test, feature = "test-support"))]
pub(crate) fn bind_claim_owner_sql() -> String {
    format!(
        "UPDATE block SET claim_owner=?2 WHERE {} AND is_origin=1 AND managed=1 AND claim_owner=?1",
        super::HELD_SQL
    )
}

pub(crate) fn operator_account_routes_sql() -> String {
    format!("UPDATE block INDEXED BY block_held_provider SET source_present=0,cleared_at=?3,cleared_by='removed',claim_owner=NULL
        WHERE {} AND kind IN ({}) AND source_present=1 AND provider=?1 AND model=?2",super::HELD_SQL,login_model_kinds())
}

/// The kinds that block one model on one login.
pub(crate) fn login_model_kinds() -> String {
    striatum_core::blocks::sql_kinds(|meaning| {
        meaning.health == striatum_core::blocks::HealthList::LoginModels
    })
}

/// The refused logins of a provider that a clear of one of its models lifts, so
/// that the model gets a new try: those refused without a reason, and those
/// without paid balance. A refusal held by the account's quota ends with it.
pub(crate) fn operator_refused_logins_sql() -> String {
    let codes = striatum_core::blocks::BILLING_CODES
        .map(|code| format!("'{code}'"))
        .join(",");
    format!(
        "UPDATE block SET source_present=0,cleared_at=?2,cleared_by='removed',claim_owner=NULL
        WHERE kind='credential' AND is_origin=1 AND source_present=1 AND provider=?1
        AND (code='credential_refused' OR (quota=0 AND code IN ({codes})))"
    )
}

// Use `block_held_credential` here and in the other credential updates below
// so SQLite seeks by `credential_id` instead of scanning every row of a `kind`.
pub(crate) fn clear_matching_credential_sql() -> String {
    format!("UPDATE block INDEXED BY block_held_credential SET source_present=0,cleared_at=?3,cleared_by='removed',claim_owner=NULL
        WHERE {} AND kind='credential' AND is_origin=1 AND source_present=1 AND credential_id=?1 AND listing_fingerprint IS ?2",super::HELD_SQL)
}

pub(crate) fn adopt_credential_fingerprint_sql() -> String {
    format!("UPDATE block INDEXED BY block_held_credential SET listing_fingerprint=?2
        WHERE {} AND kind='credential' AND is_origin=1 AND source_present=1 AND credential_id=?1 AND listing_fingerprint IS NULL",super::HELD_SQL)
}

pub(crate) fn retired_block_prune_sql() -> String {
    "DELETE FROM block WHERE rowid IN (SELECT rowid FROM block
        WHERE is_origin=1 AND cleared_by='retired' AND kind!='account' AND cleared_at<?1
        ORDER BY cleared_at LIMIT ?2)"
        .into()
}

pub(crate) fn inactive_block_prune_sql() -> String {
    format!(
        "DELETE FROM block WHERE rowid IN (SELECT rowid FROM block WHERE {} AND cleared_at<?1
        ORDER BY cleared_at LIMIT ?2)",
        super::COLLECTIBLE_SQL
    )
}
