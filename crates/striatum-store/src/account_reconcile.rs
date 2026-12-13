use std::collections::{BTreeMap, BTreeSet};

use rusqlite::{params, Connection};

use crate::{err, AccountTx, PersistedAccountReading, PersistedVaultRoster, RouteStateResult};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AccountRekey {
    pub credential: String,
    pub old: String,
    pub new: String,
    pub providers: BTreeSet<String>,
    pub incarnation: String,
    pub old_record_version: u64,
}

#[derive(Debug, Default)]
pub struct AccountRekeyKeys {
    /// (principal, conversation hash, provider)
    pub affinities: Vec<(String, String, String)>,
    /// (principal, admission id)
    pub admissions: Vec<(String, String)>,
    pub pins: BTreeSet<String>,
    pub providers: BTreeSet<String>,
}

#[derive(Debug, Default)]
pub struct AccountRekeyRows {
    pub affinities: usize,
    pub admissions: usize,
    pub pins: usize,
    pub blocks: usize,
}

const REKEY_PIN: &str = "UPDATE account_pin SET account_id=?1
    WHERE pin_id=?2 AND credential_id=?3 AND account_id=?4";
const REKEY_AFFINITY: &str = "UPDATE account_affinity SET account_id=?1
    WHERE principal=?2 AND conversation_hash=?3 AND provider=?4 AND credential_id=?5 AND account_id=?6";
const REKEY_ADMISSION: &str = "UPDATE account_admission SET account_id=?1
    WHERE principal=?2 AND admission_id=?3 AND credential_id=?4 AND account_id=?5
    AND state IN ('reserved','started','expired')";
const REKEY_CREDENTIAL_BLOCKS: &str =
    "UPDATE block INDEXED BY block_held_credential SET account_id=?1
    WHERE credential_id=?2 AND account_id=?3 AND (cleared_by IS NULL OR cleared_by='kept')
    AND (source_present=1 OR kind='observation') AND source_present=1";
const FIND_ACCOUNT_WALLS: &str = "SELECT origin_key,json_extract(origin_key,'$[0]')
    FROM block INDEXED BY block_scope WHERE provider=?1 AND credential_id IS NULL AND account_id=?2
    AND kind='account' AND source_present=1 AND (cleared_by IS NULL OR cleared_by='kept')";
const COPY_PROBE_AUTHORIZATION: &str = "INSERT INTO probe_authorization
    (owner,kind,origin_key,evidence,evidence_at,claimed_at,claim_generation)
    SELECT owner,kind,?3,evidence,evidence_at,claimed_at,claim_generation
    FROM probe_authorization WHERE owner=?1 AND kind='account' AND origin_key=?2 ON CONFLICT DO NOTHING";
const COPY_SUCCESS_PROOF: &str = "INSERT INTO success_proof(fence_id,pool_key_json,evidence_at,healed_at)
    SELECT ?2,pool_key_json,evidence_at,healed_at FROM success_proof WHERE fence_id=?1 ON CONFLICT DO NOTHING";
const INSERT_CARRIED_READING: &str = "INSERT INTO account_quota_reading
    (provider,account_id,entry_json,fetched_at,received_at,tombstoned_at)
    VALUES (?1,?2,?3,?4,?5,?6) ON CONFLICT(provider,account_id) DO NOTHING";

impl AccountTx<'_> {
    /// Commit the checkpoint with the rows it re-keys. Reloading that checkpoint
    /// must never make a partially carried identity look current.
    pub fn reconcile_vault_accounts(
        &self,
        roster: &PersistedVaultRoster,
        rekeys: &[(&AccountRekey, AccountRekeyKeys)],
        retained: &BTreeSet<String>,
        readings: &[PersistedAccountReading],
    ) -> RouteStateResult<Vec<AccountRekeyRows>> {
        #[cfg(any(test, feature = "test-support"))]
        let _entry = crate::writer_entry_trace::enter(
            "account_tx::account_reconcile::reconcile_vault_accounts",
        );
        // The authorization primary key starts with owner. Take the live
        // owner keys from the working block state rather than scanning SQL.
        let mut probe_owners = BTreeMap::<&str, Vec<&str>>::new();
        let blocks = self.working_blocks()?;
        if let Some(blocks) = &blocks {
            for row in blocks.authorizations().filter(|row| row.kind == "account") {
                probe_owners
                    .entry(&row.origin_key)
                    .or_default()
                    .push(&row.owner);
            }
        }
        let mut result = Vec::with_capacity(rekeys.len());
        let mut account_blocks = BTreeMap::<(String, &str), BTreeMap<&str, usize>>::new();
        for (index, (rekey, keys)) in rekeys.iter().enumerate() {
            let rows = rekey_live_rows(self.conn, rekey, keys).map_err(err)?;
            for provider in &keys.providers {
                account_blocks
                    .entry((provider.clone(), &rekey.old))
                    .or_default()
                    .entry(&rekey.new)
                    .or_insert(index);
            }
            result.push(rows);
        }
        // Read each source before changing any of them: two credentials can
        // switch in opposite directions in the same listing.
        let account_blocks = account_blocks
            .into_iter()
            .map(|((provider, old), targets)| {
                Ok((old, targets, account_block_keys(self.conn, &provider, old)?))
            })
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(err)?;
        for (old, targets, blocks) in account_blocks {
            let move_to = (!retained.contains(old)).then(|| *targets.keys().next().unwrap());
            for (target, index) in targets {
                for (key, fence_id) in &blocks {
                    if move_to == Some(target) {
                        move_account_block(self.conn, key, target).map_err(err)?;
                    } else {
                        copy_account_block(
                            self.conn,
                            key,
                            fence_id,
                            target,
                            roster.fetched_at,
                            probe_owners
                                .get(key.as_str())
                                .map(Vec::as_slice)
                                .unwrap_or_default(),
                        )
                        .map_err(err)?;
                    }
                    result[index].blocks += 1;
                }
            }
        }
        for reading in readings {
            // An exact reading at the destination (including a tombstone) wins
            // over carried evidence, even if an old-format reading is newer.
            self.conn
                .execute(
                    INSERT_CARRIED_READING,
                    params![
                        reading.provider,
                        reading.account_id,
                        reading.entry_json,
                        reading.fetched_at,
                        reading.received_at,
                        reading.tombstoned_at
                    ],
                )
                .map_err(err)?;
        }
        self.put_account_vault_roster(roster)?;
        Ok(result)
    }
}

fn rekey_live_rows(
    conn: &Connection,
    rekey: &AccountRekey,
    keys: &AccountRekeyKeys,
) -> rusqlite::Result<AccountRekeyRows> {
    let mut pins = 0;
    let mut pin = conn.prepare_cached(REKEY_PIN)?;
    for key in &keys.pins {
        // An admission can use a different credential than the pin it names.
        // In that case the pin is part of another login and must not move.
        pins += pin.execute(params![rekey.new, key, rekey.credential, rekey.old])?;
    }
    let mut affinity = conn.prepare_cached(REKEY_AFFINITY)?;
    for (principal, hash, provider) in &keys.affinities {
        let changed = affinity.execute(params![
            rekey.new,
            principal,
            hash,
            provider,
            rekey.credential,
            rekey.old
        ])?;
        crate::block_state::expect_changes(changed, 1, "re-keying live affinity")?;
    }
    let mut admission = conn.prepare_cached(REKEY_ADMISSION)?;
    for (principal, id) in &keys.admissions {
        let changed = admission.execute(params![
            rekey.new,
            principal,
            id,
            rekey.credential,
            rekey.old
        ])?;
        crate::block_state::expect_changes(changed, 1, "re-keying open admission")?;
    }
    let blocks = conn.execute(
        REKEY_CREDENTIAL_BLOCKS,
        params![rekey.new, rekey.credential, rekey.old],
    )?;
    Ok(AccountRekeyRows {
        affinities: keys.affinities.len(),
        admissions: keys.admissions.len(),
        pins,
        blocks,
    })
}

fn account_block_keys(
    conn: &Connection,
    provider: &str,
    account: &str,
) -> rusqlite::Result<Vec<(String, String)>> {
    let mut query = conn.prepare_cached(FIND_ACCOUNT_WALLS)?;
    let rows = query.query_map([provider, account], |row| Ok((row.get(0)?, row.get(1)?)))?;
    rows.collect()
}

const REKEY_FENCE_META: &str = "json_set(source_metadata_json,'$.fence_json',
    printf('%s', json_set(json_extract(source_metadata_json,'$.fence_json'),'$.account_id',?2)))";

fn move_account_block(conn: &Connection, key: &str, new: &str) -> rusqlite::Result<usize> {
    // The raw refusal remains the evidence token used by claims. The fence
    // projection is what names the current account to the allocator.
    conn.execute(&move_account_block_sql(), params![key, new])
}

fn move_account_block_sql() -> String {
    format!(
        "UPDATE block SET account_id=?2, source_metadata_json={REKEY_FENCE_META}
        WHERE kind='account' AND origin_key=?1"
    )
}

fn copy_account_block_sql() -> String {
    format!(
        "INSERT INTO block(kind,origin_key,provider,account_id,credential_id,model,size_class,
          principal,admission_id,observation_id,pool_key_json,listing_fingerprint,recovery_set_json,
          evidence,evidence_at,quota,classified,deadline,reset_at,next_recheck_at,reset_check_at,
          last_claimed_at,claim_generation,claim_owner,cleared_at,cleared_by,cleared_reason,
          cleared_models,source_present,managed,source_order,observed_at,created_at,recorded_at,
          last_reported_at,cooldown_until,quota_exhausted_until,reason,code,wall_class,wall_unscoped,
          scope_error,source_metadata_json)
         SELECT kind,?3,provider,?2,credential_id,model,size_class,principal,admission_id,
          observation_id,pool_key_json,listing_fingerprint,recovery_set_json,evidence,evidence_at,
          quota,classified,deadline,reset_at,next_recheck_at,reset_check_at,last_claimed_at,
          claim_generation,claim_owner,cleared_at,cleared_by,cleared_reason,cleared_models,
          source_present,managed,source_order,observed_at,created_at,recorded_at,last_reported_at,
          cooldown_until,quota_exhausted_until,reason,code,wall_class,wall_unscoped,scope_error,
          {REKEY_FENCE_META}
         FROM block WHERE kind='account' AND origin_key=?1 ON CONFLICT(kind,origin_key) DO NOTHING"
     )
}

fn copy_account_block(
    conn: &Connection,
    key: &str,
    fence_id: &str,
    new: &str,
    at: i64,
    probe_owners: &[&str],
) -> rusqlite::Result<()> {
    // A block on a credential recognizes its associated quota fences by ID
    // prefix. Preserve that prefix, but give each account its own fence ID, so
    // a later reading or success clears only that account's copy.
    let fence = format!("{fence_id}:account-carry:{at}:{new}");
    let new_key = serde_json::json!([fence]).to_string();
    conn.execute(&copy_account_block_sql(), params![key, new, new_key])?;
    let mut copy = conn.prepare_cached(COPY_PROBE_AUTHORIZATION)?;
    for owner in probe_owners {
        copy.execute(params![owner, key, new_key])?;
    }
    conn.execute(COPY_SUCCESS_PROOF, params![fence_id, fence])?;
    Ok(())
}

#[cfg(test)]
#[path = "account_reconcile/query_plan_tests.rs"]
mod query_plan_tests;
