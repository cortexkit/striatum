use super::*;

#[test]
fn reconcile_statements_seek_by_key_and_never_scan_a_table() {
    let scratch = cortexkit_test_support::ScratchDir::new("account-reconcile-plans");
    let store = crate::SqliteRouteStateStore::open(&crate::dev_descriptor(
        "account-reconcile-plans",
        scratch.join("store.db").to_string_lossy(),
    ))
    .unwrap();
    store
        .with_writer_for_test(|conn| {
            for (name, sql, index) in [
                (
                    "pin update",
                    REKEY_PIN,
                    Some("sqlite_autoindex_account_pin_1"),
                ),
                (
                    "affinity update",
                    REKEY_AFFINITY,
                    Some("sqlite_autoindex_account_affinity_1"),
                ),
                (
                    "admission update",
                    REKEY_ADMISSION,
                    Some("sqlite_autoindex_account_admission_1"),
                ),
                (
                    "credential block update",
                    REKEY_CREDENTIAL_BLOCKS,
                    Some("block_held_credential"),
                ),
                (
                    "account wall lookup",
                    FIND_ACCOUNT_WALLS,
                    Some("block_scope"),
                ),
                (
                    "account wall move",
                    &move_account_block_sql(),
                    Some("sqlite_autoindex_block_1"),
                ),
                (
                    "account wall copy",
                    &copy_account_block_sql(),
                    Some("sqlite_autoindex_block_1"),
                ),
                (
                    "probe authorization copy",
                    COPY_PROBE_AUTHORIZATION,
                    Some("sqlite_autoindex_probe_authorization_1"),
                ),
                (
                    "success proof copy",
                    COPY_SUCCESS_PROOF,
                    Some("sqlite_autoindex_success_proof_1"),
                ),
                ("quota fallback insert", INSERT_CARRIED_READING, None),
                (
                    "roster checkpoint upsert",
                    crate::routing_checkpoints::PUT_ACCOUNT_VAULT_ROSTER,
                    None,
                ),
            ] {
                let mut query = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?;
                let args = std::iter::repeat_n(rusqlite::types::Null, query.parameter_count());
                let details = query
                    .query_map(rusqlite::params_from_iter(args), |row| {
                        row.get::<_, String>(3)
                    })?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                println!("{name}: {details:?}");
                if let Some(index) = index {
                    assert!(
                        details
                            .iter()
                            .any(|plan| plan.starts_with("SEARCH ") && plan.contains(index)),
                        "{name}: {details:?}"
                    );
                }
                assert!(
                    !details.iter().any(|plan| plan.starts_with("SCAN ")),
                    "{name}: {details:?}"
                );
            }
            Ok(())
        })
        .unwrap();
}
