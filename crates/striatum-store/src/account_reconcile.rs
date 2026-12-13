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
pub struct AccountRekeyRows {
    /// (principal, conversation hash, provider)
    pub affinities: Vec<(String, String, String)>,
    /// (principal, admission id)
    pub admissions: Vec<(String, String)>,
    pub pins: usize,
    pub blocks: usize,
}

fn keys<const N: usize>(
    conn: &Connection,
    sql: &str,
    rekey: &AccountRekey,
) -> rusqlite::Result<Vec<[String; N]>> {
    let mut statement = conn.prepare(sql)?;
    let rows = statement.query_map(params![rekey.credential, rekey.old, rekey.new], |row| {
        (0..N)
            .map(|i| row.get::<_, String>(i))
            .collect::<rusqlite::Result<Vec<_>>>()
    })?;
    rows.map(|row| row.map(|row| row.try_into().expect("one value per RETURNING column")))
        .collect()
}

impl AccountTx<'_> {
    /// Commit the checkpoint with the rows it re-keys. Reloading that checkpoint
    /// must never make a partially carried identity look current.
    pub fn reconcile_vault_accounts(
        &self,
        roster: &PersistedVaultRoster,
        rekeys: &[AccountRekey],
        retained: &BTreeSet<String>,
        readings: &[PersistedAccountReading],
    ) -> RouteStateResult<Vec<AccountRekeyRows>> {
        #[cfg(any(test, feature = "test-support"))]
        let _entry = crate::writer_entry_trace::enter(
            "account_tx::account_reconcile::reconcile_vault_accounts",
        );
        let mut result = Vec::with_capacity(rekeys.len());
        let mut account_blocks = BTreeMap::<(String, &str), BTreeMap<&str, usize>>::new();
        for (index, rekey) in rekeys.iter().enumerate() {
            let args = params![rekey.credential, rekey.old, rekey.new];
            let pins = self.conn.execute(
                "UPDATE account_pin SET account_id=?3 WHERE credential_id=?1 AND account_id=?2 AND (
                    EXISTS(SELECT 1 FROM account_affinity a WHERE a.pin_id=account_pin.pin_id)
                    OR EXISTS(SELECT 1 FROM account_admission a WHERE a.pin_id=account_pin.pin_id
                        AND a.state IN ('reserved','started','expired')))", args,
            ).map_err(err)?;
            let affinities: Vec<_> = keys::<3>(
                self.conn,
                "UPDATE account_affinity SET account_id=?3 WHERE credential_id=?1 AND account_id=?2
                 RETURNING principal,conversation_hash,provider",
                rekey,
            )
            .map_err(err)?
            .into_iter()
            .map(|[a, b, c]| (a, b, c))
            .collect();
            let admissions = keys::<2>(self.conn,
                "UPDATE account_admission SET account_id=?3 WHERE credential_id=?1 AND account_id=?2
                 AND state IN ('reserved','started','expired') RETURNING principal,admission_id", rekey,
            ).map_err(err)?.into_iter().map(|[a,b]| (a,b)).collect();
            let blocks = self
                .conn
                .execute(
                    "UPDATE block SET account_id=?3 WHERE credential_id=?1 AND account_id=?2
                  AND source_present=1 AND (cleared_by IS NULL OR cleared_by='kept')",
                    args,
                )
                .map_err(err)?;
            let mut providers = rekey.providers.clone();
            providers.extend(affinities.iter().map(|(_, _, provider)| provider.clone()));
            let mut observed = self.conn.prepare(
                "SELECT DISTINCT provider FROM account_admission WHERE credential_id=?1 AND account_id IN (?2,?3)",
            ).map_err(err)?;
            for provider in observed
                .query_map(params![rekey.credential, rekey.old, rekey.new], |row| {
                    row.get::<_, String>(0)
                })
                .map_err(err)?
            {
                providers.insert(provider.map_err(err)?);
            }
            for provider in providers {
                account_blocks
                    .entry((provider, &rekey.old))
                    .or_default()
                    .entry(&rekey.new)
                    .or_insert(index);
            }
            result.push(AccountRekeyRows {
                affinities,
                admissions,
                pins,
                blocks,
            });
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
                        copy_account_block(self.conn, key, fence_id, target, roster.fetched_at)
                            .map_err(err)?;
                    }
                    result[index].blocks += 1;
                }
            }
        }
        for reading in readings {
            // An exact reading at the destination (including a tombstone) wins
            // over carried evidence, even if an old-format reading is newer.
            self.conn.execute(
                "INSERT INTO account_quota_reading (provider,account_id,entry_json,fetched_at,received_at,tombstoned_at)
                 VALUES (?1,?2,?3,?4,?5,?6) ON CONFLICT(provider,account_id) DO NOTHING",
                params![reading.provider, reading.account_id, reading.entry_json, reading.fetched_at,
                    reading.received_at, reading.tombstoned_at],
            ).map_err(err)?;
        }
        self.put_account_vault_roster(roster)?;
        Ok(result)
    }
}

const ACCOUNT_WALL: &str = "kind='account' AND credential_id IS NULL AND source_present=1
    AND (cleared_by IS NULL OR cleared_by='kept')";

fn account_block_keys(
    conn: &Connection,
    provider: &str,
    account: &str,
) -> rusqlite::Result<Vec<(String, String)>> {
    let mut query = conn.prepare(&format!(
        "SELECT origin_key,json_extract(origin_key,'$[0]') FROM block WHERE provider=?1 AND account_id=?2 AND {ACCOUNT_WALL}"
    ))?;
    let rows = query.query_map([provider, account], |row| Ok((row.get(0)?, row.get(1)?)))?;
    rows.collect()
}

const REKEY_FENCE_META: &str = "json_set(source_metadata_json,'$.fence_json',
    printf('%s', json_set(json_extract(source_metadata_json,'$.fence_json'),'$.account_id',?2)))";

fn move_account_block(conn: &Connection, key: &str, new: &str) -> rusqlite::Result<usize> {
    // The raw refusal remains the evidence token used by claims. The fence
    // projection is what names the current account to the allocator.
    conn.execute(
        &format!(
            "UPDATE block SET account_id=?2, source_metadata_json={REKEY_FENCE_META}
         WHERE kind='account' AND origin_key=?1"
        ),
        params![key, new],
    )
}

fn copy_account_block(
    conn: &Connection,
    key: &str,
    fence_id: &str,
    new: &str,
    at: i64,
) -> rusqlite::Result<()> {
    // Keep the source id's prefix: credential quota walls link their holds by
    // that prefix. Distinct suffixes let each account heal independently.
    let fence = format!("{fence_id}:account-carry:{at}:{new}");
    let new_key = serde_json::json!([fence]).to_string();
    conn.execute(&format!(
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
    ), params![key,new,new_key])?;
    conn.execute(
        "INSERT INTO probe_authorization(owner,kind,origin_key,evidence,evidence_at,claimed_at,claim_generation)
         SELECT owner,kind,?2,evidence,evidence_at,claimed_at,claim_generation
         FROM probe_authorization WHERE kind='account' AND origin_key=?1 ON CONFLICT DO NOTHING",
        params![key,new_key],
    )?;
    conn.execute(
        "INSERT INTO success_proof(fence_id,pool_key_json,evidence_at,healed_at)
         SELECT ?2,pool_key_json,evidence_at,healed_at FROM success_proof
         WHERE fence_id=?1 ON CONFLICT DO NOTHING",
        params![fence_id, fence],
    )?;
    Ok(())
}
