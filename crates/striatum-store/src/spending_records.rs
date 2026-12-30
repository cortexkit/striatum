use std::{collections::BTreeMap, sync::Arc};

use rusqlite::{params, Row};
use striatum_core::route_state_store::{RouteStateStoreError, StoreErrorKind};

use crate::{err, AccountTx, RouteStateResult, STATE_DIVERGED};

#[path = "spending_retention.rs"]
mod retention;
pub use retention::SpendingRetention;
#[path = "spending_approval_index.rs"]
mod approval_index;
pub use approval_index::ApprovalIndex;

/// Recorded principal and public admission ID, including session scope in
/// the principal. Neither component is an allocator-internal storage key.
pub type SpendingRunKey = (String, String);

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReleaseExclusion {
    pub issuer: String,
    pub hold_id: String,
    pub principal: String,
    pub request_id: String,
    pub admission_id: String,
    pub written_at_ms: i64,
    pub retain_until_ms: i64,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct ApprovalIssuerKey {
    pub issuer: String,
    pub principal: String,
    pub admission_id: String,
    pub card_id: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ApprovalIssuer {
    pub key: ApprovalIssuerKey,
    pub spending_request_id: Option<String>,
    pub run_admission_id: Option<String>,
    pub resolved: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RecoveredRunHold {
    pub run: SpendingRunKey,
    pub issuer: String,
    pub hold_id: Option<String>,
    pub inherited: bool,
    /// Expiry of a paid placement that routing must return if it goes unused.
    pub return_until_ms: Option<i64>,
}

/// Writer forks share unchanged maps. Mutations mirror the SQL change in the
/// working copy; a rolled-back command discards that copy with its savepoint.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SpendingRecords {
    exclusions: Arc<BTreeMap<(String, String), ReleaseExclusion>>,
    approvals: Arc<BTreeMap<ApprovalIssuerKey, ApprovalIssuer>>,
    approval_index: Arc<ApprovalIndex>,
    recovered: Arc<BTreeMap<SpendingRunKey, RecoveredRunHold>>,
}

fn validate(kind: &str, required: &[&str], optional: &[Option<&str>]) -> RouteStateResult<()> {
    if required
        .iter()
        .copied()
        .chain(optional.iter().flatten().copied())
        .any(str::is_empty)
    {
        return Err(err(format!("invalid saved spending {kind}")));
    }
    Ok(())
}

impl ReleaseExclusion {
    fn validate(&self) -> RouteStateResult<()> {
        validate(
            "release exclusion",
            &[
                &self.issuer,
                &self.hold_id,
                &self.principal,
                &self.request_id,
                &self.admission_id,
            ],
            &[],
        )
    }

    fn key(&self) -> (String, String) {
        (self.issuer.clone(), self.hold_id.clone())
    }
}

impl ApprovalIssuer {
    fn validate(&self) -> RouteStateResult<()> {
        validate(
            "approval issuer",
            &[
                &self.key.issuer,
                &self.key.principal,
                &self.key.admission_id,
                &self.key.card_id,
            ],
            &[
                self.spending_request_id.as_deref(),
                self.run_admission_id.as_deref(),
            ],
        )
    }
}

impl RecoveredRunHold {
    fn validate(&self) -> RouteStateResult<()> {
        if self.return_until_ms.is_some() && (self.hold_id.is_none() || self.inherited) {
            return Err(err("a return duty requires a hold placed for its own run"));
        }
        validate(
            "recovered run hold",
            &[&self.run.0, &self.run.1, &self.issuer],
            &[self.hold_id.as_deref()],
        )
    }
}

fn read_flag(row: &Row<'_>, column: usize) -> rusqlite::Result<bool> {
    match row.get::<_, i64>(column)? {
        0 => Ok(false),
        1 => Ok(true),
        value => Err(rusqlite::Error::IntegralValueOutOfRange(column, value)),
    }
}

impl AccountTx<'_> {
    /// Full load for startup, writer reloads and isolated store copies without
    /// a working state. Live requests use the records already in memory.
    pub fn load_spending_records(&self) -> RouteStateResult<SpendingRecords> {
        #[cfg(any(test, feature = "test-support"))]
        let _writer_entry =
            crate::writer_entry_trace::enter("account_tx::spending_records::load_spending_records");
        #[cfg(any(test, feature = "test-support"))]
        if historical_fixture_has_no_spending_tables(self.conn).map_err(err)? {
            return Ok(SpendingRecords::default());
        }
        let mut exclusions = BTreeMap::new();
        let mut stmt = self
            .conn
            .prepare(
                "SELECT issuer, hold_id, principal, request_id, admission_id, written_at_ms,
                        retain_until_ms FROM spending_release_exclusion",
            )
            .map_err(err)?;
        for row in stmt
            .query_map([], |row| {
                Ok(ReleaseExclusion {
                    issuer: row.get(0)?,
                    hold_id: row.get(1)?,
                    principal: row.get(2)?,
                    request_id: row.get(3)?,
                    admission_id: row.get(4)?,
                    written_at_ms: row.get(5)?,
                    retain_until_ms: row.get(6)?,
                })
            })
            .map_err(err)?
        {
            let record = row.map_err(err)?;
            record.validate()?;
            exclusions.insert(record.key(), record);
        }

        let mut approvals = BTreeMap::new();
        let mut approval_index = ApprovalIndex::default();
        let mut stmt = self.conn.prepare(
            "SELECT issuer, principal, admission_id, card_id, spending_request_id, run_admission_id,
                    resolved FROM spending_approval_issuer",
        ).map_err(err)?;
        for row in stmt
            .query_map([], |row| {
                Ok(ApprovalIssuer {
                    key: ApprovalIssuerKey {
                        issuer: row.get(0)?,
                        principal: row.get(1)?,
                        admission_id: row.get(2)?,
                        card_id: row.get(3)?,
                    },
                    spending_request_id: row.get(4)?,
                    run_admission_id: row.get(5)?,
                    resolved: read_flag(row, 6)?,
                })
            })
            .map_err(err)?
        {
            let record = row.map_err(err)?;
            record.validate()?;
            approval_index.insert(&record);
            approvals.insert(record.key.clone(), record);
        }

        let mut recovered = BTreeMap::new();
        let mut stmt = self
            .conn
            .prepare(
                "SELECT principal, admission_id, issuer, hold_id, inherited, return_until_ms
             FROM spending_recovered_run_hold",
            )
            .map_err(err)?;
        for row in stmt
            .query_map([], |row| {
                Ok(RecoveredRunHold {
                    run: (row.get(0)?, row.get(1)?),
                    issuer: row.get(2)?,
                    hold_id: row.get(3)?,
                    inherited: read_flag(row, 4)?,
                    return_until_ms: row.get(5)?,
                })
            })
            .map_err(err)?
        {
            let record = row.map_err(err)?;
            record.validate()?;
            recovered.insert(record.run.clone(), record);
        }
        Ok(SpendingRecords {
            exclusions: Arc::new(exclusions),
            approvals: Arc::new(approvals),
            approval_index: Arc::new(approval_index),
            recovered: Arc::new(recovered),
        })
    }
}

#[cfg(any(test, feature = "test-support"))]
fn historical_fixture_has_no_spending_tables(
    conn: &rusqlite::Connection,
) -> rusqlite::Result<bool> {
    // Some historical fixtures deliberately run current readers before
    // upgrading. Production always migrates before loading these records.
    let objects: u32 = conn.query_row(
        "SELECT count(*) FROM main.sqlite_schema WHERE name IN
         ('spending_release_exclusion', 'spending_approval_issuer', 'spending_recovered_run_hold')",
        [],
        |row| row.get(0),
    )?;
    if objects != 0 {
        return Ok(false);
    }
    let version = crate::history::version(conn, crate::ROUTE_STATE_NAMESPACE)?;
    Ok((1..121).contains(&version))
}

fn expect_changed(result: rusqlite::Result<usize>) -> RouteStateResult<()> {
    if result.map_err(err)? != 1 {
        return Err(RouteStateStoreError::new(
            StoreErrorKind::Diverged,
            format!("{STATE_DIVERGED}: spending records differ from the working state"),
        ));
    }
    Ok(())
}

impl SpendingRecords {
    pub fn release_is_excluded(&self, issuer: &str, hold_id: &str) -> bool {
        self.exclusions
            .contains_key(&(issuer.to_owned(), hold_id.to_owned()))
    }

    pub fn exclusions(&self) -> &BTreeMap<(String, String), ReleaseExclusion> {
        &self.exclusions
    }

    pub fn approvals(&self) -> &BTreeMap<ApprovalIssuerKey, ApprovalIssuer> {
        &self.approvals
    }

    pub fn approvals_for_work<'a>(
        &'a self,
        work: &SpendingRunKey,
        run: Option<&SpendingRunKey>,
    ) -> impl Iterator<Item = &'a ApprovalIssuer> + use<'a> {
        self.approval_index
            .work(work, run)
            .map(move |key| &self.approvals[key])
    }

    pub fn approvals_for_card<'a>(
        &'a self,
        issuer: &str,
        principal: &str,
        card: &str,
    ) -> impl Iterator<Item = &'a ApprovalIssuer> + use<'a> {
        self.approval_index
            .card(issuer, principal, card)
            .map(move |key| &self.approvals[key])
    }

    pub fn approvals_for_request<'a>(
        &'a self,
        issuer: &str,
        principal: &str,
        request: &str,
    ) -> impl Iterator<Item = &'a ApprovalIssuer> + use<'a> {
        self.approval_index
            .request(issuer, principal, request)
            .map(move |key| &self.approvals[key])
    }

    pub fn recovered(&self) -> &BTreeMap<SpendingRunKey, RecoveredRunHold> {
        &self.recovered
    }

    /// Returns true only for the command that wrote the exclusion.
    pub fn exclude_release(
        &mut self,
        tx: &AccountTx<'_>,
        row: &ReleaseExclusion,
    ) -> RouteStateResult<bool> {
        row.validate()?;
        let key = row.key();
        if self.exclusions.contains_key(&key) {
            return Ok(false);
        }
        expect_changed(tx.conn.execute(
            "INSERT INTO spending_release_exclusion
             (issuer, hold_id, principal, request_id, admission_id, written_at_ms, retain_until_ms)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7) ON CONFLICT (issuer, hold_id) DO NOTHING",
            params![
                row.issuer,
                row.hold_id,
                row.principal,
                row.request_id,
                row.admission_id,
                row.written_at_ms,
                row.retain_until_ms
            ],
        ))?;
        Arc::make_mut(&mut self.exclusions).insert(key, row.clone());
        Ok(true)
    }

    pub fn save_approval_issuer(
        &mut self,
        tx: &AccountTx<'_>,
        row: &ApprovalIssuer,
    ) -> RouteStateResult<bool> {
        row.validate()?;
        let key = &row.key;
        if let Some(stored) = self.approvals.get(key) {
            let Some(request) = row.spending_request_id.as_deref() else {
                return Ok(false);
            };
            if stored.spending_request_id.is_some() {
                return Ok(false);
            }
            expect_changed(tx.conn.execute(
                "UPDATE spending_approval_issuer SET spending_request_id = ?5
                 WHERE issuer = ?1 AND principal = ?2 AND admission_id = ?3 AND card_id = ?4
                 AND spending_request_id IS NULL",
                params![
                    key.issuer,
                    key.principal,
                    key.admission_id,
                    key.card_id,
                    row.spending_request_id
                ],
            ))?;
            Arc::make_mut(&mut self.approvals)
                .get_mut(key)
                .unwrap()
                .spending_request_id
                .clone_from(&row.spending_request_id);
            Arc::make_mut(&mut self.approval_index).attach_request(key, request);
        } else {
            expect_changed(tx.conn.execute(
                "INSERT INTO spending_approval_issuer
                 (issuer, principal, admission_id, card_id, spending_request_id, run_admission_id, resolved)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
                 ON CONFLICT (issuer, principal, admission_id, card_id) DO NOTHING",
                params![key.issuer, key.principal, key.admission_id, key.card_id, row.spending_request_id,
                        row.run_admission_id, row.resolved],
            ))?;
            Arc::make_mut(&mut self.approvals).insert(key.clone(), row.clone());
            Arc::make_mut(&mut self.approval_index).insert(row);
        }
        Ok(true)
    }

    /// The caller identifies each row of the resolved card and retains the
    /// rows needed to distinguish a stored replay from an outstanding card.
    pub fn resolve_approval_issuer(
        &mut self,
        tx: &AccountTx<'_>,
        key: &ApprovalIssuerKey,
        retain_for_replay: bool,
    ) -> RouteStateResult<bool> {
        let Some(row) = self.approvals.get(key) else {
            return Ok(false);
        };
        if retain_for_replay && row.resolved {
            return Ok(false);
        }
        let sql = if retain_for_replay {
            "UPDATE spending_approval_issuer SET resolved = 1
             WHERE issuer = ?1 AND principal = ?2 AND admission_id = ?3 AND card_id = ?4"
        } else {
            "DELETE FROM spending_approval_issuer
             WHERE issuer = ?1 AND principal = ?2 AND admission_id = ?3 AND card_id = ?4"
        };
        expect_changed(tx.conn.execute(
            sql,
            params![key.issuer, key.principal, key.admission_id, key.card_id],
        ))?;
        let approvals = Arc::make_mut(&mut self.approvals);
        if retain_for_replay {
            approvals.get_mut(key).unwrap().resolved = true;
        } else {
            let row = approvals
                .remove(key)
                .expect("the resolved card was present");
            Arc::make_mut(&mut self.approval_index).remove(&row);
        }
        Ok(true)
    }

    /// First binding only. A caller that finds an existing row must inspect
    /// it before relying on the incoming issuer or hold.
    pub fn insert_recovered_run_hold(
        &mut self,
        tx: &AccountTx<'_>,
        row: &RecoveredRunHold,
    ) -> RouteStateResult<bool> {
        row.validate()?;
        if self.recovered.contains_key(&row.run) {
            return Ok(false);
        }
        expect_changed(tx.conn.execute(
            "INSERT INTO spending_recovered_run_hold (principal, admission_id, issuer, hold_id, inherited, return_until_ms)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6) ON CONFLICT (principal, admission_id) DO NOTHING",
            params![row.run.0, row.run.1, row.issuer, row.hold_id, row.inherited, row.return_until_ms],
        ))?;
        Arc::make_mut(&mut self.recovered).insert(row.run.clone(), row.clone());
        Ok(true)
    }

    /// The caller checks whether the issuer's verdict permits replacing the
    /// hold ID and whether the resulting hold is inherited. The issuer cannot
    /// change, and a stale expected row changes nothing.
    pub fn replace_recovered_run_hold(
        &mut self,
        tx: &AccountTx<'_>,
        expected: &RecoveredRunHold,
        hold_id: Option<String>,
        inherited: bool,
        return_until_ms: Option<i64>,
    ) -> RouteStateResult<bool> {
        let updated = RecoveredRunHold {
            hold_id,
            inherited,
            return_until_ms,
            ..expected.clone()
        };
        if self.recovered.get(&expected.run) != Some(expected) || &updated == expected {
            return Ok(false);
        }
        updated.validate()?;
        expect_changed(tx.conn.execute(
            "UPDATE spending_recovered_run_hold SET hold_id = ?7, inherited = ?8, return_until_ms = ?9
             WHERE principal = ?1 AND admission_id = ?2 AND issuer = ?3 AND hold_id IS ?4
                 AND inherited = ?5 AND return_until_ms IS ?6",
            params![expected.run.0, expected.run.1, expected.issuer, expected.hold_id, expected.inherited,
                    expected.return_until_ms, updated.hold_id, updated.inherited, updated.return_until_ms],
        ))?;
        Arc::make_mut(&mut self.recovered).insert(updated.run.clone(), updated);
        Ok(true)
    }
}
