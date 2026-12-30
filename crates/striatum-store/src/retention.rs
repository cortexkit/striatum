//! Bounded retention deletes for the routing store's append-only logs:
//! account-selection history, runner observations and their event keys,
//! per-message usage, the per-head failure copy of the decision ledger,
//! routing/v1 replay records, continuation answers, speed samples, call
//! counts, retired fence origins, unscored-model sightings and the quota
//! reading log. (The route-decision ledger, `model_route_decisions`, is pruned
//! through `RouteStateStore::delete_decisions_older_than`, and its scoring
//! detail compacted in `decision_detail.rs`.)
//!
//! Every method here deletes at most `limit` rows in one short transaction
//! and reports how much it did, so the caller can run several small batches
//! with pauses between them, off the request path, instead of one long
//! delete that holds the store's single connection. Deleting rows does not
//! shrink the database file: SQLite reuses the freed pages for new rows, and
//! only a VACUUM gives the space back to the operating system.
//!
//! Account-selection history, and what keeps a row:
//! - Shadow decisions (`mode = 'shadow'`) came from the retired shadow mode,
//!   which ran the allocator for nobody. Nothing writes or reads them any
//!   more, so [`SqliteRouteStateStore::purge_shadow_decisions`] deletes them
//!   all, oldest first. A long-running install holds over a million of them;
//!   one delete of all of them took about 26 seconds on such a store, which is
//!   why they go in batches rather than inside a migration.
//! - Every other account row is served history, kept for the configured
//!   window after its last activity and then deleted leaf first: an
//!   admission once every time it carries is past the window, also while its
//!   conversation is still in use, because some conversations never end and
//!   would otherwise keep every admission they ever made. A retained v1 reply
//!   still needs its allocation to verify the cost rule on replay; an affinity row
//!   (with every pin generation of its conversation) once its idle expiry is
//!   past the module's grace period, its lease has ended, and no remaining
//!   admission or hold names one of those pins; a hold once it is past the
//!   window; an old orphan pin once no conversation affinity, admission or
//!   hold names it; a serve decision once it is past the window and no pin,
//!   admission or hold references it. Previous-pin links are explanatory
//!   metadata, not a chain the allocator follows.

use rusqlite::{params, Connection, Transaction};
use striatum_core::RouteStateResult;

use super::{err, SqliteRouteStateStore, DECISION_MODE_SERVE};
use crate::account_selection::run_evidence::{HAS_BILLING_MARKER, SIGNED_OUT_RUN};

mod run_evidence;

/// `account_decision.mode` of the retired shadow decisions.
const RETIRED_SHADOW_MODE: &str = "shadow";

/// What one affinity retention batch deleted: conversation affinity rows,
/// and the pin generations that went with them.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct AffinityRetentionBatch {
    pub affinities: usize,
    pub pins: usize,
}

pub type AffinityRetentionKey = (String, String, String);

/// Position in the expiry index. Rowid breaks ties without sorting a large
/// group of conversations that happen to expire at the same instant.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AffinityRetentionPosition {
    pub expires_at: i64,
    pub rowid: i64,
}

/// A bounded reader scan, including progress past rows references still keep.
#[derive(Debug, Clone, Default)]
pub struct AffinityRetentionPlan {
    pub keys: Vec<AffinityRetentionKey>,
    pub examined: usize,
    pub last: Option<AffinityRetentionPosition>,
}

// Used both on the pooled reader and for the writer's keyed recheck. Every
// retained admission protects its pin, including continuation reservations.
const AFFINITY_UNREFERENCED: &str = "NOT EXISTS (SELECT 1 FROM account_pin p \
    JOIN account_admission a ON a.pin_id=p.pin_id \
    WHERE p.principal=f.principal AND p.conversation_hash=f.conversation_hash \
      AND p.provider=f.provider) \
  AND NOT EXISTS (SELECT 1 FROM account_pin p JOIN {holds} h ON h.pin_id=p.pin_id \
    WHERE p.principal=f.principal AND p.conversation_hash=f.conversation_hash \
      AND p.provider=f.provider)";

/// A decision a pin, admission or hold still names is kept, so the history
/// stays explainable while anything in the store points at it. (These names
/// carry no foreign key: a backup may restore `account_decision` empty, so the
/// referencing rows must not depend on it.)
const DECISION_UNREFERENCED: &str = "NOT EXISTS (SELECT 1 FROM account_pin p \
       WHERE p.decision_id = account_decision.decision_id) \
     AND NOT EXISTS (SELECT 1 FROM account_admission a \
       WHERE a.decision_id = account_decision.decision_id) \
     AND NOT EXISTS (SELECT 1 FROM {holds} h \
        WHERE h.decision_id = account_decision.decision_id)";

const PIN_UNREFERENCED: &str = "NOT EXISTS (SELECT 1 FROM account_affinity f \
    WHERE f.principal=p.principal AND f.conversation_hash=p.conversation_hash \
      AND f.provider=p.provider) \
  AND NOT EXISTS (SELECT 1 FROM account_admission a WHERE a.pin_id=p.pin_id) \
  AND NOT EXISTS (SELECT 1 FROM {holds} h WHERE h.pin_id=p.pin_id)";

fn limit_param(limit: usize) -> i64 {
    i64::try_from(limit).unwrap_or(i64::MAX)
}

/// Key-pool retention, each found by a range on its retention-clock index:
/// the release time of a released lease, else its deadline; the end time of
/// an ended session binding, else its idle expiry.
const POOL_LEASE_PRUNE_SQL: &str = "DELETE FROM pool_key_lease WHERE rowid IN ( \
       SELECT rowid FROM pool_key_lease INDEXED BY pool_key_lease_by_end \
       WHERE COALESCE(released_at, valid_until) < ?1 \
       ORDER BY COALESCE(released_at, valid_until) LIMIT ?2)";
const POOL_SESSION_PRUNE_SQL: &str = "DELETE FROM pool_session_affinity WHERE rowid IN ( \
       SELECT rowid FROM pool_session_affinity INDEXED BY pool_session_affinity_by_end \
       WHERE COALESCE(ended_at, expires_at) < ?1 \
       ORDER BY COALESCE(ended_at, expires_at) LIMIT ?2)";

/// Parent-failure retention, found by a range on the outcome-time index so a
/// batch reads only the rows it deletes plus one.
pub(crate) const PARENT_FAILURE_PRUNE_SQL: &str =
    "DELETE FROM model_route_parent_failures WHERE rowid IN ( \
       SELECT rowid FROM model_route_parent_failures \
         INDEXED BY model_route_parent_failures_by_outcome \
       WHERE COALESCE(outcome_at, 0) < ?1 ORDER BY COALESCE(outcome_at, 0) LIMIT ?2)";

/// An account admission that still holds a run open: reserved and not yet
/// started, or started and not yet finished.
const LIVE_ADMISSION_STATES: &str = "('reserved', 'started')";

mod v1;

/// What one routing/v1 decision retention batch deleted: decision bindings,
/// and the report records that went with them.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct V1DecisionRetentionBatch {
    pub decisions: usize,
    pub reports: usize,
    pub deliveries: usize,
}

impl SqliteRouteStateStore {
    /// When something was last recorded, up to `until_ms`: selections, account
    /// requests, quota readings and the list of logins.
    pub fn newest_recorded_at(&self, until_ms: i64) -> RouteStateResult<Option<i64>> {
        self.store
            .with_read(|conn| {
                conn.query_row(
                    "SELECT MAX(at) FROM (
                       SELECT MAX(created_at) AS at FROM model_route_decisions WHERE created_at<=?1
                       UNION ALL
                       SELECT MAX(created_at_ms) FROM routing_v1_decision WHERE created_at_ms<=?1
                       UNION ALL
                       SELECT MAX(received_at) FROM account_quota_reading WHERE received_at<=?1
                       UNION ALL
                       SELECT MAX(fetched_at) FROM account_vault_roster WHERE fetched_at<=?1)",
                    [until_ms],
                    |row| row.get(0),
                )
            })
            .map_err(err)
    }
}

impl SqliteRouteStateStore {
    /// Plan history deletion on a pooled reader; the writer rechecks only
    /// these row identities, so a row a late report changed since stays.
    pub fn plan_account_admissions(
        &self,
        before: i64,
        limit: usize,
        now_ms: i64,
    ) -> RouteStateResult<Vec<i64>> {
        self.store
            .with_read(|conn| {
                let mut statement = conn.prepare(&format!(
                    "WITH sources AS MATERIALIZED ({USED_OFFER_SOURCES}) {}",
                    admission_candidates(false)
                ))?;
                let rows = statement.query_map(
                    params![
                        before,
                        limit_param(limit),
                        now_ms,
                        now_ms.saturating_sub(30 * 60 * 1_000)
                    ],
                    |row| row.get(0),
                )?;
                rows.collect::<rusqlite::Result<Vec<_>>>()
            })
            .map_err(err)
    }
    /// Plan at most `scan_limit` expiry-index entries on a pooled reader, not
    /// the writer. The caller keeps `last` across passes so protected entries
    /// are examined only once per sweep. A plan never authorizes a delete:
    /// the account command rechecks every candidate against current state.
    pub fn plan_account_affinities(
        &self,
        before: i64,
        lease_before: i64,
        after: Option<AffinityRetentionPosition>,
        scan_limit: usize,
    ) -> RouteStateResult<AffinityRetentionPlan> {
        self.with_history_reader(|conn| {
            let holds = crate::history::hold_source(conn)?;
            let after = after.unwrap_or(AffinityRetentionPosition {
                expires_at: i64::MIN,
                rowid: i64::MIN,
            });
            let mut statement = conn.prepare(&format!(
                "WITH candidates AS MATERIALIZED ( \
                   SELECT rowid,principal,conversation_hash,provider,expires_at,lease_valid_until \
                   FROM account_affinity INDEXED BY account_affinity_by_expiry \
                   WHERE expires_at < ?1 AND (expires_at,rowid) > (?2,?3) \
                   ORDER BY expires_at,rowid LIMIT ?4) \
                 SELECT f.rowid,f.principal,f.conversation_hash,f.provider,f.expires_at, \
                   COALESCE(f.lease_valid_until,0)<=?5 AND {} \
                 FROM candidates f ORDER BY f.expires_at,f.rowid",
                AFFINITY_UNREFERENCED.replace("{holds}", &holds)
            ))?;
            let mut plan = AffinityRetentionPlan::default();
            let mut rows = statement.query(params![
                before,
                after.expires_at,
                after.rowid,
                limit_param(scan_limit),
                lease_before
            ])?;
            while let Some(row) = rows.next()? {
                plan.examined += 1;
                plan.last = Some(AffinityRetentionPosition {
                    expires_at: row.get(4)?,
                    rowid: row.get(0)?,
                });
                if row.get::<_, bool>(5)? {
                    plan.keys.push((row.get(1)?, row.get(2)?, row.get(3)?));
                }
            }
            Ok(plan)
        })
        .map_err(err)
    }

    fn delete_unreferenced_decisions(
        &self,
        mode: &str,
        created_before: i64,
        limit: usize,
    ) -> RouteStateResult<usize> {
        let keys = self
            .with_history_reader(|conn| {
                let holds = crate::history::hold_source(conn)?;
                let mut statement = conn.prepare(&format!(
                "SELECT decision_id FROM account_decision INDEXED BY account_decision_by_mode_time \
                 WHERE mode=?1 AND created_at<?2 AND {} \
                 ORDER BY created_at LIMIT ?3", DECISION_UNREFERENCED.replace("{holds}", &holds)
            ))?;
                let rows = statement
                    .query_map(params![mode, created_before, limit_param(limit)], |row| {
                        row.get::<_, String>(0)
                    })?;
                rows.collect::<rusqlite::Result<Vec<_>>>()
            })
            .map_err(err)?;
        if keys.is_empty() {
            return Ok(0);
        }
        let keys = serde_json::to_string(&keys).map_err(err)?;
        self.store
            .with_conn(|conn| {
                let archive = self.history.as_ref().map(|history| &*history.archive);
                crate::history::with_archive(conn, archive, || {
                    if archive.is_some() {
                        self.store.record_archive_attachment();
                    }
                    let tx = crate::write_transaction(conn)?;
                    let holds = crate::history::hold_source(&tx)?;
                    let count = tx.execute(
                        &format!(
                            "DELETE FROM account_decision \
                         WHERE decision_id IN (SELECT value FROM json_each(?3)) \
                           AND mode = ?1 AND created_at < ?2 AND {}",
                            DECISION_UNREFERENCED.replace("{holds}", &holds)
                        ),
                        params![mode, created_before, keys],
                    )?;
                    tx.commit()?;
                    Ok(count)
                })
            })
            .map_err(err)
    }

    fn retention_write<T>(
        &self,
        batch: impl FnOnce(&Transaction<'_>) -> rusqlite::Result<T>,
    ) -> RouteStateResult<T> {
        self.store
            .with_conn(|conn: &Connection| {
                let tx = crate::write_transaction(conn)?;
                let result = batch(&tx)?;
                tx.commit()?;
                Ok(result)
            })
            .map_err(err)
    }

    /// Delete at most `limit` retired shadow decisions, oldest first. A shadow
    /// row never had a pin, admission or hold; one that somehow does is kept
    /// rather than failing the batch.
    pub fn purge_shadow_decisions(&self, limit: usize) -> RouteStateResult<usize> {
        self.delete_unreferenced_decisions(RETIRED_SHADOW_MODE, i64::MAX, limit)
    }

    /// Delete at most `limit` serve decisions created before `created_before`
    /// (Unix milliseconds), oldest first, skipping any a pin, admission or
    /// hold still references.
    pub fn prune_serve_decisions(
        &self,
        created_before: i64,
        limit: usize,
    ) -> RouteStateResult<usize> {
        self.delete_unreferenced_decisions(DECISION_MODE_SERVE, created_before, limit)
    }

    /// Delete at most `limit` admissions whose every time (commit, validity,
    /// lease, start, release and finish) is before `before` (Unix
    /// milliseconds), oldest first. Demand only counts an admission committed
    /// after its account's latest reading, so an admission this old charges
    /// nothing a fresh reading could still need. Its window must also be
    /// closed at `now_ms`, and its observations and moved-run reservations
    /// must be old. A conversation that is still in use doesn't keep its old
    /// admissions. Used-offer sources outlive the started rows they succeed
    /// so deleting history cannot revive a departed account's count.
    #[cfg(any(test, feature = "test-support"))]
    pub fn prune_account_admissions(
        &self,
        before: i64,
        limit: usize,
        now_ms: i64,
    ) -> RouteStateResult<usize> {
        self.refuse_state_blind_admission_write("prune_account_admissions")?;
        let keys = self.plan_account_admissions(before, limit, now_ms)?;
        if keys.is_empty() {
            return Ok(0);
        }
        self.account_command(crate::AccountCommandKind::Maintenance, move |tx| {
            tx.delete_account_admissions_returning(before, &keys, now_ms)
                .map(|rows| rows.len())
        })
    }

    /// Delete at most `limit` holds created before `before` (Unix
    /// milliseconds), oldest first. A hold is a retry answer that lapses
    /// within minutes; only the decision row it names keeps any meaning.
    pub fn prune_account_holds(&self, before: i64, limit: usize) -> RouteStateResult<usize> {
        if let Some(deleted) = self.prune_history(crate::history::Kind::Hold, before, limit)? {
            return Ok(deleted);
        }
        self.store
            .with_conn(|conn: &Connection| {
                conn.execute(
                    "DELETE FROM account_hold WHERE rowid IN ( \
                       SELECT rowid FROM account_hold INDEXED BY account_hold_by_created \
                       WHERE created_at < ?1 ORDER BY created_at LIMIT ?2)",
                    params![before, limit_param(limit)],
                )
            })
            .map_err(err)
    }

    /// Delete at most `limit` old orphan pins, oldest first. A conversation
    /// with any affinity keeps its generations for whole-conversation cleanup.
    /// Every retained admission protects its pin (including a continuation's
    /// reservation), as do holds. Pin bodies are not cached in account state.
    #[cfg(any(test, feature = "test-support"))]
    pub fn prune_account_pins(&self, before: i64, limit: usize) -> RouteStateResult<usize> {
        self.refuse_state_blind_admission_write("prune_account_pins")?;
        let keys = self.plan_account_pins(before, limit)?;
        if keys.is_empty() {
            return Ok(0);
        }
        self.account_command(crate::AccountCommandKind::HistoryMaintenance, move |tx| {
            tx.delete_account_pins(before, &keys)
                .map(|deleted| deleted.len())
        })
    }

    /// Find unreferenced history on a pooled reader. The writer checks the
    /// references again by pin identity, since planning does not reserve rows.
    pub fn plan_account_pins(&self, before: i64, limit: usize) -> RouteStateResult<Vec<String>> {
        self.with_history_reader(|conn| {
            let holds = crate::history::hold_source(conn)?;
            let mut statement = conn.prepare(&format!(
                "SELECT p.pin_id FROM account_pin p INDEXED BY account_pin_by_created \
                 WHERE p.created_at<?1 AND {} ORDER BY p.created_at LIMIT ?2",
                PIN_UNREFERENCED.replace("{holds}", &holds)
            ))?;
            let rows =
                statement.query_map(params![before, limit_param(limit)], |row| row.get(0))?;
            rows.collect::<rusqlite::Result<Vec<_>>>()
        })
        .map_err(err)
    }

    /// Delete at most `limit` conversation affinity rows whose idle expiry and
    /// lease are before / at `before` (Unix milliseconds), together with every
    /// pin generation of the same conversation, in one transaction. A
    /// conversation is kept while any stored admission or hold still names
    /// one of its pins; their retention batches remove those first.
    #[cfg(any(test, feature = "test-support"))]
    pub fn prune_account_affinities(
        &self,
        before: i64,
        limit: usize,
    ) -> RouteStateResult<AffinityRetentionBatch> {
        self.refuse_state_blind_admission_write("prune_account_affinities")?;
        let keys = self
            .plan_account_affinities(before, before, None, limit)?
            .keys;
        if keys.is_empty() {
            return Ok(AffinityRetentionBatch::default());
        }
        self.account_command(crate::AccountCommandKind::HistoryMaintenance, move |tx| {
            tx.delete_account_affinities_returning(&keys, before, before)
                .map(|(batch, _)| batch)
        })
    }

    /// Delete at most `limit` runner observations received before
    /// `received_before` (Unix milliseconds), oldest first. An observation a
    /// held fence or exclusion still names is kept, as is a bound backoff whose
    /// deadline is later than the cutoff (even with a zero-day log window). A
    /// cleared fence keeps its block row, which is what guards against
    /// replaying it, so it no longer keeps its observation.
    /// Trusted sign-in evidence also stays through the retention window after
    /// the last admission of its run closes. An independent billing refusal
    /// stays while its admission is started, or for an admission-less report,
    /// while the matching continuation only excluded the credential for this
    /// run and the run has a started admission. A continuation that already
    /// blocked the credential for all runs can supersede the report.
    pub fn prune_account_observations(
        &self,
        received_before: i64,
        limit: usize,
    ) -> RouteStateResult<usize> {
        self.account_command(crate::AccountCommandKind::Maintenance, move |tx| {
            tx.prune_account_observations_returning(received_before, limit)
                .map(|rows| rows.len())
        })
    }

    /// Delete at most `limit` runner-event keys (`account_observation_event`)
    /// received before `received_before` (Unix milliseconds), oldest first.
    /// A key only has to outlive a runner's retry of the same event; it is
    /// pruned on its own window, independently of the observation log.
    pub fn prune_observation_events(
        &self,
        received_before: i64,
        limit: usize,
    ) -> RouteStateResult<usize> {
        self.account_command(crate::AccountCommandKind::Maintenance, move |tx| {
            tx.prune_observation_events(received_before, limit)
        })
    }

    /// Delete at most `limit` key-pool rows whose retention clock is before
    /// `before` (Unix milliseconds), oldest first: leases that were released
    /// or ran past their deadline, then session bindings that ended or idled
    /// out. Serving reads only live leases and bindings; a renewal names its
    /// lease within the lease's ten-minute lifetime, and a renewal naming a
    /// lease that is gone is answered by recreating it.
    pub fn prune_pool_key_history(&self, before: i64, limit: usize) -> RouteStateResult<usize> {
        self.account_command(crate::AccountCommandKind::Maintenance, move |tx| {
            tx.prune_pool_key_history(before, limit)
        })
    }

    /// Delete at most `limit` rows of `model_route_parent_failures` whose
    /// outcome is before `outcome_before` (Unix milliseconds), oldest first.
    /// A trigger removes a row together with its decision, but a decision
    /// ledger restored empty from a backup leaves rows no ledger delete will
    /// ever reach; this keeps the table bounded by the decision window either
    /// way. A row without an outcome time counts as time 0 and goes in the
    /// first batch. The table's only reader, route.select's check for which
    /// of a parent session's recent workers were refused on content-policy
    /// grounds, reads only rows whose outcome time is in its recent window,
    /// so such a row is never read.
    pub fn prune_parent_failures(
        &self,
        outcome_before: i64,
        limit: usize,
    ) -> RouteStateResult<usize> {
        self.store
            .with_conn(|conn: &Connection| {
                conn.execute(
                    PARENT_FAILURE_PRUNE_SQL,
                    params![outcome_before, limit_param(limit)],
                )
            })
            .map_err(err)
    }

    /// Delete at most `limit` per-message usage rows observed before
    /// `observed_before` (Unix milliseconds), oldest first.
    pub fn prune_route_usage(&self, observed_before: i64, limit: usize) -> RouteStateResult<usize> {
        self.store
            .with_conn(|conn: &Connection| {
                conn.execute(
                    "DELETE FROM model_route_usage WHERE rowid IN ( \
                       SELECT rowid FROM model_route_usage INDEXED BY model_route_usage_observed_idx \
                       WHERE observed_at < ?1 ORDER BY observed_at LIMIT ?2)",
                    params![observed_before, limit_param(limit)],
                )
            })
            .map_err(err)
    }
}

impl SqliteRouteStateStore {
    /// Run one retention batch in the store's write transaction
    /// ([`crate::write_transaction`]), committing it when the batch succeeds.

    /// Delete at most `limit` routing/v1 decision bindings created and expired
    /// before `before` (Unix milliseconds), oldest first, together with their
    /// report and per-delivery replay records. A binding is kept while a live
    /// account admission names it as its model decision, and while a stored
    /// continuation names it as its own or its previous decision (continuation
    /// rows go once their run is over; see
    /// [`Self::prune_account_continuations`]).
    pub fn prune_v1_decisions(
        &self,
        before: i64,
        limit: usize,
    ) -> RouteStateResult<V1DecisionRetentionBatch> {
        let keys = self.plan_v1_retention(v1::Replay::Decision, before, limit)?;
        self.account_command(crate::AccountCommandKind::Maintenance, move |tx| {
            tx.prune_v1_decisions(before, &keys)
        })
    }

    /// Delete at most `limit` routing/v1 first-report records created before
    /// `before` whose decision binding is gone (pruned, or never written).
    /// Without its binding a report on that decision is refused as unknown,
    /// so the record can no longer answer a replay.
    pub fn prune_orphan_v1_reports(&self, before: i64, limit: usize) -> RouteStateResult<usize> {
        self.prune_orphan_v1_replays(v1::Replay::Report, before, limit)
    }

    /// Delete at most `limit` per-delivery report records created before
    /// `before` whose decision binding is gone, for the same reason as
    /// [`Self::prune_orphan_v1_reports`].
    pub fn prune_orphan_v1_report_deliveries(
        &self,
        before: i64,
        limit: usize,
    ) -> RouteStateResult<usize> {
        self.prune_orphan_v1_replays(v1::Replay::Delivery, before, limit)
    }

    /// Delete at most `limit` routing/v1 admission replay records created
    /// before `before`, oldest first. A record is kept while the account
    /// admission it answered is live, found by the same principal and id or by
    /// the model decision its body cites, so a runner re-sending an admission
    /// for a run still in flight gets the first answer back.
    pub fn prune_v1_admissions(&self, before: i64, limit: usize) -> RouteStateResult<usize> {
        let keys = self.plan_v1_retention(v1::Replay::Admission, before, limit)?;
        self.account_command(crate::AccountCommandKind::Maintenance, move |tx| {
            tx.prune_v1_admissions(before, &keys)
        })
    }

    /// Delete at most `limit` routing/v1 route-affinity rows last updated
    /// before `before`, oldest first. The row only steers the next selection
    /// for its key back to a warm prompt cache, which is long gone by then.
    pub fn prune_v1_affinities(&self, before: i64, limit: usize) -> RouteStateResult<usize> {
        self.account_command(crate::AccountCommandKind::Maintenance, move |tx| {
            tx.prune_v1_affinities(before, limit)
        })
    }

    /// Delete at most `limit` continuation answers (`account_continue`) whose
    /// run is over and whose own times (offer deadline, use, release) are all
    /// before `before`. The run is over when neither the run's original
    /// admission nor the offer's reservation is still reserved or started, and
    /// neither finished or was released at or after `before`. An admission
    /// already deleted by account retention counts as over. A used offer also
    /// outlives every started row it succeeds, and a predecessor outlives any
    /// continuation naming its decision, so restart resolves the same source.
    /// Marked billing answers instead use every started admission of the run
    /// and the last close, even when the answer had no offer clock of its own.
    /// A block-writing marker also outlives matching exclusion-only markers.
    #[cfg(any(test, feature = "test-support"))]
    pub fn prune_account_continuations(
        &self,
        before: i64,
        limit: usize,
    ) -> RouteStateResult<usize> {
        self.refuse_state_blind_admission_write("prune_account_continuations")?;
        let keys = self.plan_account_continuations(before, limit)?;
        if keys.is_empty() {
            return Ok(0);
        }
        self.account_command(crate::AccountCommandKind::Maintenance, move |tx| {
            tx.delete_account_continuations_returning(before, &keys)
                .map(|deleted| deleted.len())
        })
    }

    /// Find continuation answers due for deletion on a pooled reader, so the
    /// single account writer only rechecks these rows by key. A plan never
    /// authorizes a delete: rows can change between planning and the write.
    pub fn plan_account_continuations(
        &self,
        before: i64,
        limit: usize,
    ) -> RouteStateResult<Vec<i64>> {
        self.store
            .with_read(|conn| {
                let mut statement = conn.prepare(&continuation_candidates(false))?;
                let rows =
                    statement.query_map(params![before, limit_param(limit)], |row| row.get(0))?;
                rows.collect::<rusqlite::Result<Vec<_>>>()
            })
            .map_err(err)
    }

    /// Delete at most `limit` generation-speed samples, oldest first: every
    /// sample observed before `cap_before`, and every sample at or before
    /// `read_window_start` that is not among the newest `keep_newest` of its
    /// route and served population (service tier and speed). Observed speed
    /// reads only samples after `read_window_start`, so nothing it reads is
    /// deleted.
    pub fn prune_speed_samples(
        &self,
        read_window_start: i64,
        cap_before: i64,
        keep_newest: usize,
        limit: usize,
    ) -> RouteStateResult<usize> {
        self.retention_write(|tx| {
            tx.execute(
                "DELETE FROM model_route_speed_samples WHERE rowid IN ( \
                   SELECT s.rowid FROM model_route_speed_samples s \
                     INDEXED BY model_route_speed_samples_by_observed \
                   WHERE s.observed_at <= ?1 \
                     AND (s.observed_at < ?2 OR (SELECT COUNT(*) FROM ( \
                       SELECT 1 FROM model_route_speed_samples n \
                       WHERE n.route_key = s.route_key \
                         AND n.population_service_tier IS s.population_service_tier \
                         AND n.population_speed IS s.population_speed \
                         AND n.observed_at > s.observed_at \
                       LIMIT ?3)) >= ?3) \
                   ORDER BY s.observed_at LIMIT ?4)",
                params![
                    read_window_start,
                    cap_before,
                    limit_param(keep_newest),
                    limit_param(limit)
                ],
            )
        })
    }

    /// Delete at most `limit` call-count rows last called before `before`,
    /// oldest first. Once no row that old remains, the call window's start
    /// moves up to `before`: a method, shape and principal with no row then
    /// truthfully had no call since the window start. Rows that stay keep
    /// their whole count, which can include calls before the new start; an
    /// over-count only ever keeps a handler alive.
    pub fn prune_routing_call_counts(&self, before: i64, limit: usize) -> RouteStateResult<usize> {
        self.retention_write(|tx| {
            let deleted = tx.execute(
                "DELETE FROM routing_call_count WHERE rowid IN ( \
                   SELECT rowid FROM routing_call_count INDEXED BY routing_call_count_by_last_called \
                   WHERE last_called_at_ms < ?1 ORDER BY last_called_at_ms LIMIT ?2)",
                params![before, limit_param(limit)],
            )?;
            let idle_left: bool = tx.query_row(
                "SELECT EXISTS (SELECT 1 FROM routing_call_count WHERE last_called_at_ms < ?1)",
                [before],
                |row| row.get(0),
            )?;
            if !idle_left {
                tx.execute(
                    "UPDATE routing_call_window SET started_at_ms = ?1 \
                     WHERE singleton = 1 AND started_at_ms < ?1",
                    [before],
                )?;
            }
            Ok(deleted)
        })
    }

    /// Delete at most `limit` physical rows in total across retired blocks,
    /// absent-source residue and the retirement archive, older than `before`.
    /// The returned count includes every relation so a full batch tells the
    /// retention drain to continue. These rows can no longer block routing.
    /// Account fence ids stay stored so a delayed repeat of the same fence
    /// cannot insert it again.
    pub fn prune_retired_fence_origins(
        &self,
        before: i64,
        limit: usize,
    ) -> RouteStateResult<usize> {
        self.account_command(crate::AccountCommandKind::Maintenance, move |tx| {
            tx.prune_retired_fence_origins(before, limit)
        })
    }

    /// Delete at most `limit` unscored-model sightings last seen before
    /// `before`, oldest first. A model admitted again later is recorded as
    /// newly seen.
    pub fn prune_unscored_admissible_models(
        &self,
        before: i64,
        limit: usize,
    ) -> RouteStateResult<usize> {
        self.retention_write(|tx| {
            tx.execute(
                "DELETE FROM routing_unscored_admissible_models WHERE rowid IN ( \
                   SELECT rowid FROM routing_unscored_admissible_models \
                     INDEXED BY routing_unscored_admissible_models_by_last_seen \
                   WHERE last_seen_ms < ?1 ORDER BY last_seen_ms LIMIT ?2)",
                params![before, limit_param(limit)],
            )
        })
    }

    /// Delete inactive reachability sightings in bounded oldest-first batches.
    pub fn prune_unscored_reachable_models(
        &self,
        before: i64,
        limit: usize,
    ) -> RouteStateResult<usize> {
        self.retention_write(|tx| {
            tx.execute(
                "DELETE FROM routing_unscored_reachable_models WHERE rowid IN ( \
                   SELECT rowid FROM routing_unscored_reachable_models \
                     INDEXED BY routing_unscored_reachable_models_by_last_seen \
                   WHERE last_seen_ms < ?1 ORDER BY last_seen_ms LIMIT ?2)",
                params![before, limit_param(limit)],
            )
        })
    }

    /// Delete at most `limit` quota readings observed before `before`, oldest
    /// first.
    pub fn prune_quota_reading_log(&self, before: i64, limit: usize) -> RouteStateResult<usize> {
        if let Some(deleted) = self.prune_history(crate::history::Kind::Quota, before, limit)? {
            return Ok(deleted);
        }
        self.retention_write(|tx| {
            tx.execute(
                "DELETE FROM quota_reading_log \
                 WHERE (account_key, window_key, observed_at) IN ( \
                   SELECT account_key, window_key, observed_at FROM quota_reading_log \
                     INDEXED BY quota_reading_log_observed_idx \
                   WHERE observed_at < ?1 ORDER BY observed_at LIMIT ?2)",
                params![before, limit_param(limit)],
            )
        })
    }
}

// Match the loader's succession rule, including a predecessor reservation
// rather than the original admission when a run has moved more than once.
const USED_OFFER_SOURCES: &str = "
    SELECT c.principal, c.selection_id, c.run_id, l.admission_id AS left_id,
           l.provider, l.account_id, c.used_at_ms
    FROM account_continue c
    LEFT JOIN account_continue p
      ON p.principal=c.principal AND p.admission_id=c.admission_id
     AND p.run_id=c.run_id AND p.decision_id=c.previous_decision_id
    JOIN account_admission l ON l.principal=c.principal
     AND l.admission_id=COALESCE(p.reservation_id,c.admission_id)
    WHERE c.decision_id IS NOT NULL AND c.used_at_ms IS NOT NULL";

/// The latest of a continuation answer's own times, its retention clock. The
/// index `account_continue_by_last_time` holds the same expression.
const CONTINUATION_LAST_TIME: &str =
    "MAX(COALESCE(c.valid_until_ms, 0), COALESCE(c.used_at_ms, 0), COALESCE(c.released_at_ms, 0))";

/// Continuation answers due for deletion (see
/// [`SqliteRouteStateStore::prune_account_continuations`] for the rules).
/// Unkeyed, a pooled reader plans from a range of the retention-clock index;
/// keyed, the account writer rechecks only the planned rowids in `?3`. A used
/// offer's own source (the admission it moved from) is found by key from the
/// offer itself, which is the only used offer with its principal and
/// selection id, instead of materializing every used offer in the store.
fn continuation_candidates(keyed: bool) -> String {
    let source = if keyed {
        "WHERE c.rowid IN (SELECT value FROM json_each(?3)) AND"
    } else {
        "INDEXED BY account_continue_by_last_time WHERE"
    };
    // A marked answer needs no old source once the run ends. Requiring its
    // original admission to disappear would pin the answer and its close
    // clock to each other when the original admission closed last.
    let keeps_evidence = run_evidence::run_keeps_evidence("c.principal", "c.run_id");
    let covers_exclusion = run_evidence::billing_marker_covers_exclusion("c");
    format!(
        "SELECT c.rowid FROM account_continue c {source} {CONTINUATION_LAST_TIME} < ?1
          AND CASE WHEN {HAS_BILLING_MARKER} THEN NOT {keeps_evidence} AND NOT {covers_exclusion} ELSE
          NOT (c.used_at_ms IS NOT NULL AND EXISTS (
            SELECT 1 FROM account_admission parent
            WHERE parent.principal=c.principal AND parent.admission_id=c.admission_id
              AND parent.state IN ('reserved','started','finished','released')))
          AND NOT EXISTS (SELECT 1 FROM account_admission a
            WHERE a.principal = c.principal
              AND a.admission_id IN (c.admission_id, c.reservation_id)
              AND (a.state IN {LIVE_ADMISSION_STATES}
                OR COALESCE(a.finished_at, 0) >= ?1
                OR COALESCE(a.released_at, 0) >= ?1))
          AND NOT EXISTS (SELECT 1 FROM account_admission l
            JOIN account_admission s
              ON s.principal=l.principal AND s.run_id=c.run_id
             AND s.provider=l.provider AND s.account_id=l.account_id
            WHERE c.decision_id IS NOT NULL AND c.used_at_ms IS NOT NULL
              AND l.principal=c.principal
              AND l.admission_id=COALESCE((SELECT p.reservation_id FROM account_continue p
                  WHERE p.principal=c.principal AND p.admission_id=c.admission_id
                    AND p.run_id=c.run_id AND p.decision_id=c.previous_decision_id),
                c.admission_id)
              AND s.state='started'
              AND (s.admission_id=l.admission_id
                OR (s.request_mode!='renew' AND s.started_at<c.used_at_ms)))
          AND NOT EXISTS (SELECT 1 FROM account_continue n
            WHERE n.principal=c.principal AND n.admission_id=c.admission_id
              AND n.run_id=c.run_id AND n.previous_decision_id=c.decision_id)
          END
         ORDER BY c.rowid LIMIT ?2"
    )
}

const PRUNED_CONTINUATION_COLUMNS: &str = "rowid, principal, selection_id, admission_id, run_id, \
     previous_decision_id, decision_id, used_at_ms IS NOT NULL";

fn pruned_continuation(row: &rusqlite::Row<'_>) -> rusqlite::Result<crate::PrunedContinuation> {
    Ok(crate::PrunedContinuation {
        rowid: row.get(0)?,
        principal: row.get(1)?,
        selection_id: row.get(2)?,
        admission_id: row.get(3)?,
        run_id: row.get(4)?,
        previous_decision_id: row.get(5)?,
        decision_id: row.get(6)?,
        used: row.get(7)?,
    })
}

// A used offer names the run's original admission. For later moves, the
// predecessor offer's reservation overrides that original admission as the
// source of the move. Find both cases by the admission being checked rather
// than materializing every used offer for its principal.
fn has_used_offer_from(admission: &str, offer_filter: &str) -> String {
    const PREDECESSOR: &str = "p.principal=u.principal AND p.admission_id=u.admission_id
        AND p.run_id=u.run_id AND p.decision_id=u.previous_decision_id";
    format!(
        "EXISTS (
        SELECT 1 FROM account_continue u INDEXED BY account_continue_by_admission
        WHERE u.principal={admission}.principal AND u.admission_id={admission}.admission_id
          AND u.decision_id IS NOT NULL AND u.used_at_ms IS NOT NULL
          AND NOT EXISTS (SELECT 1 FROM account_continue p
              WHERE {PREDECESSOR} AND p.reservation_id IS NOT NULL)
          {offer_filter}
        UNION ALL
        SELECT 1 FROM account_continue p INDEXED BY account_continue_by_reservation
        CROSS JOIN account_continue u INDEXED BY account_continue_previous
        WHERE p.principal={admission}.principal AND p.reservation_id={admission}.admission_id
          AND {PREDECESSOR}
          AND u.decision_id IS NOT NULL AND u.used_at_ms IS NOT NULL
          {offer_filter})"
    )
}

fn has_succeeded_started_admission(keyed: bool) -> String {
    if keyed {
        let dependent_source = has_used_offer_from("s", "");
        let dependent = format!("AND EXISTS (
            SELECT 1 FROM account_admission s INDEXED BY account_admission_started_by_run
            WHERE s.principal=a.principal AND s.run_id=u.run_id
              AND s.provider=a.provider AND s.account_id=a.account_id AND s.state='started'
              AND (s.admission_id=a.admission_id OR (s.request_mode!='renew' AND s.started_at<u.used_at_ms))
              AND NOT {dependent_source})");
        has_used_offer_from("a", &dependent)
    } else {
        "EXISTS (SELECT 1 FROM sources u
             JOIN account_admission s ON s.principal=u.principal AND s.run_id=u.run_id
              AND s.provider=u.provider AND s.account_id=u.account_id
             WHERE u.principal=a.principal AND u.left_id=a.admission_id AND s.state='started'
               AND (s.admission_id=u.left_id OR (s.request_mode!='renew' AND s.started_at<u.used_at_ms))
               AND NOT EXISTS (SELECT 1 FROM sources x
                 WHERE x.principal=s.principal AND x.left_id=s.admission_id))".into()
    }
}

// The cutoff and the pass clock are separate: a short retention window must
// not remove a still-open reservation or a recently observed started run.
fn admission_due_by_values(a: &str) -> String {
    let open_evidence = run_evidence::admission_keeps_open_evidence(a);
    let provisional = crate::account_selection::provisional_pin_sql(a);
    let attached = crate::account_selection::attached_renewal_sql(a);
    format!(
        "{a}.committed_at < ?1
         AND {a}.admission_valid_until < ?1
         AND ({a}.lease_valid_until < ?1 OR ({a}.started_at IS NULL AND {provisional}))
         AND COALESCE({a}.started_at,0) < ?1
         AND COALESCE({a}.released_at,0) < ?1
         AND COALESCE({a}.finished_at,0) < ?1
         AND ({a}.last_observed_at IS NULL OR {a}.last_observed_at < ?1)
         AND ({a}.state NOT IN ('reserved','started')
           OR ({a}.state='reserved' AND {a}.admission_valid_until <= ?3)
           OR ({a}.state='started' AND (
             ({a}.started_at IS NULL AND {a}.last_observed_at IS NULL)
             OR MAX(COALESCE({a}.last_observed_at,{a}.started_at),
                     COALESCE({a}.started_at,{a}.last_observed_at)) <= ?4)))
         AND NOT ({a}.state='reserved' AND {attached})
         AND NOT {open_evidence}"
    )
}

// An admission's age is judged by its own times, never by whether its
// conversation is still in use: some conversations never end, and keeping
// their admissions would keep every row they ever wrote, walked again by each
// pass and read by each start.
//
// Two kinds of request look an admission up after its run is over, and its own
// times cover both:
// - A fork names its parent admission, which must stay resolvable for one hour
//   after the parent's pin lapsed (`admission_valid_until` if it never
//   started, otherwise `lease_valid_until`). Both have to be before the
//   cutoff, which the settings keep at least seven days back.
// - A new request asks what its conversation's current pin and newest
//   admission say. Each use that extends the conversation's affinity, by
//   seven days, also writes an admission whose lease ends after that use. So
//   the affinity expires before its newest admission is past the window. An
//   older admission on the same pin says only that the pin served once,
//   longer ago than an idle affinity lasts.
//
// The clauses below protect rows that other stored rows still need.
fn admission_candidates(keyed: bool) -> String {
    let due = admission_due_by_values("a");
    let reservation_due = admission_due_by_values("r");
    let protects_source = has_succeeded_started_admission(keyed);
    let close_clock = run_evidence::admission_is_close_clock("a");
    let without_v1_replay = v1::ALLOCATION_WITHOUT_V1_REPLAY;
    let source = if keyed {
        "WHERE a.rowid IN (SELECT value FROM json_each(?5)) AND"
    } else {
        "INDEXED BY account_admission_by_committed WHERE"
    };
    format!(
        "SELECT a.rowid FROM account_admission a {source} {due} AND {without_v1_replay}
        AND NOT EXISTS (SELECT 1 FROM account_continue used
            JOIN account_admission parent ON parent.principal=used.principal
             AND parent.admission_id=used.admission_id
            WHERE used.decision_id=a.model_decision_id AND used.reservation_id=a.admission_id
              AND used.principal=a.principal AND used.used_at_ms IS NOT NULL
              AND parent.state IN ('reserved','started','finished','released'))
        AND NOT EXISTS (SELECT 1 FROM account_continue c
            JOIN account_admission r ON r.principal=c.principal AND r.admission_id=c.reservation_id
            WHERE c.principal=a.principal AND c.admission_id=a.admission_id
              AND c.run_id=a.run_id AND r.state IN ('reserved','started')
              AND NOT ({reservation_due}))
         AND NOT {protects_source}
          AND NOT {close_clock}
         ORDER BY a.committed_at LIMIT ?2"
    )
}

fn admission_delete_sql(keyed: bool) -> String {
    let candidates = admission_candidates(keyed);
    let sources = if keyed {
        String::new()
    } else {
        format!("WITH sources AS MATERIALIZED ({USED_OFFER_SOURCES}) ")
    };
    format!(
        "{sources}DELETE FROM account_admission WHERE rowid IN ({candidates})
             RETURNING rowid, principal, admission_id, conversation_hash, provider,
               account_id, pin_id, pin_generation, state, charged, committed_at,
               started_at IS NOT NULL"
    )
}

#[cfg(test)]
mod regression_tests;

#[cfg(test)]
mod lookup_tests;

#[cfg(test)]
mod run_evidence_tests;

#[cfg(test)]
fn normalize_plan_line(line: &str) -> String {
    // SQLite 3.54 labels covering-index reads and EXISTS early-outs. Both
    // preserve or improve the seek; compare the index and bounds, not the label.
    let line = line.replace("USING COVERING INDEX ", "USING INDEX ");
    if let Some((alias, rest)) = line.strip_prefix("SEARCH ").and_then(|s| s.split_once(' ')) {
        if let Some(index) = rest.strip_prefix("EXISTS USING ") {
            return format!("SEARCH {alias} USING {index}");
        }
    }
    line
}

#[cfg(test)]
mod admission_plan_tests {
    use super::*;

    /// A pass walks only the rows due by time, through the commit-time index,
    /// and looks up by key whatever may still need each of them.
    #[test]
    fn admission_prune_plan_ranges_over_due_rows_and_keys_their_protectors() {
        let scratch = cortexkit_test_support::ScratchDir::new("admission-prune-plan");
        let store = SqliteRouteStateStore::open(&crate::dev_descriptor(
            "admission-prune-plan",
            scratch.path().join("state.db").to_string_lossy(),
        ))
        .unwrap();
        store
            .store
            .with_read(|conn| {
                for keyed in [false, true] {
                    let candidates = admission_candidates(keyed);
                    let sql = if keyed {
                        format!("EXPLAIN QUERY PLAN {candidates}")
                    } else {
                        format!("EXPLAIN QUERY PLAN WITH sources AS MATERIALIZED ({USED_OFFER_SOURCES}) {candidates}")
                    };
                    let mut statement = conn.prepare(&sql)?;
                    let values = if keyed {
                        vec![
                            0.into(),
                            8.into(),
                            0.into(),
                            0.into(),
                            rusqlite::types::Value::Text("[]".into()),
                        ]
                    } else {
                        vec![0.into(), 8.into(), 0.into(), 0.into()]
                    };
                    let plan = statement
                        .query_map(rusqlite::params_from_iter(values), |row| {
                            row.get::<_, String>(3)
                        })?
                        .collect::<rusqlite::Result<Vec<_>>>()?;
                    let plan: Vec<_> = plan.iter().map(|line| normalize_plan_line(line)).collect();
                    let source = if keyed {
                        "SEARCH a USING INTEGER PRIMARY KEY"
                    } else {
                        "SEARCH a USING INDEX account_admission_by_committed (committed_at<?)"
                    };
                    for wanted in [
                        source,
                        "SEARCH parent USING INDEX sqlite_autoindex_account_admission_1 (principal=? AND admission_id=?)",
                        "SEARCH r USING INDEX sqlite_autoindex_account_admission_1 (principal=? AND admission_id=?)",
                    ] {
                        assert!(
                            plan.iter().any(|line| line.starts_with(wanted)),
                            "missing {wanted}: {plan:?}"
                        );
                    }
                    assert!(
                        !plan.iter().any(|line| ["a", "parent", "r", "used"]
                            .iter()
                            .any(|alias| line.starts_with(&format!("SCAN {alias} "))
                                || line == &format!("SCAN {alias}"))),
                        "{plan:?}"
                    );
                    // Oldest first comes from the index, not from sorting
                    // every due row before the limit applies.
                    assert!(
                        keyed || !plan.iter().any(|line| line.contains("TEMP B-TREE")),
                        "{plan:?}"
                    );
                }
                Ok(())
            })
            .unwrap();
    }
}

impl crate::AccountTx<'_> {
    /// Delete only planned identities that are still old and unreferenced.
    pub fn delete_account_pins(
        &self,
        before: i64,
        keys: &[String],
    ) -> RouteStateResult<Vec<crate::PinGenerationRow>> {
        #[cfg(any(test, feature = "test-support"))]
        let _writer_entry =
            crate::writer_entry_trace::enter("account_tx::retention::delete_account_pins");
        let keys = serde_json::to_string(keys).map_err(err)?;
        self.command_sql(|tx| {
            let holds = crate::history::hold_source(tx)?;
            let mut statement = tx.prepare(&format!(
                "DELETE FROM account_pin AS p WHERE pin_id IN (SELECT value FROM json_each(?2)) \
                 AND created_at<?1 AND {} \
                 RETURNING principal, conversation_hash, provider, pin_generation",
                PIN_UNREFERENCED.replace("{holds}", &holds)
            ))?;
            let rows = statement.query_map(
                params![before, keys],
                crate::account_selection::pin_generation_from_row,
            )?;
            rows.collect::<rusqlite::Result<Vec<_>>>()
        })
        .map_err(err)
    }

    pub fn prune_account_pins(
        &self,
        before: i64,
        limit: usize,
    ) -> RouteStateResult<Vec<crate::PinGenerationRow>> {
        #[cfg(any(test, feature = "test-support"))]
        let _writer_entry =
            crate::writer_entry_trace::enter("account_tx::retention::prune_account_pins");
        self.retention_write(|tx| {
            let holds = crate::history::hold_source(tx)?;
            let mut statement = tx.prepare(&format!(
                "DELETE FROM account_pin WHERE rowid IN ( \
                   SELECT p.rowid FROM account_pin p INDEXED BY account_pin_by_created \
                   WHERE p.created_at < ?1 AND {} \
                    ORDER BY p.created_at LIMIT ?2) \
                 RETURNING principal, conversation_hash, provider, pin_generation",
                PIN_UNREFERENCED.replace("{holds}", &holds)
            ))?;
            let rows = statement.query_map(
                params![before, limit_param(limit)],
                crate::account_selection::pin_generation_from_row,
            )?;
            rows.collect::<rusqlite::Result<Vec<_>>>()
        })
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn prune_account_admissions(
        &self,
        before: i64,
        limit: usize,
        now_ms: i64,
    ) -> RouteStateResult<usize> {
        self.prune_account_admissions_returning(before, limit, now_ms)
            .map(|deleted| deleted.len())
    }

    /// Compare unkeyed eligibility against the keyed retention path, including
    /// the identities of rows the module's in-memory indexes must forget.
    #[cfg(any(test, feature = "test-support"))]
    pub fn prune_account_admissions_returning(
        &self,
        before: i64,
        limit: usize,
        now_ms: i64,
    ) -> RouteStateResult<Vec<crate::PrunedAdmission>> {
        self.prune_admission_rows(before, limit, now_ms, None)
    }

    pub fn delete_account_admissions_returning(
        &self,
        before: i64,
        keys: &[i64],
        now_ms: i64,
    ) -> RouteStateResult<Vec<crate::PrunedAdmission>> {
        #[cfg(any(test, feature = "test-support"))]
        let _writer_entry = crate::writer_entry_trace::enter(
            "account_tx::retention::delete_account_admissions_returning",
        );
        self.prune_admission_rows(before, keys.len(), now_ms, Some(keys))
    }

    fn prune_admission_rows(
        &self,
        before: i64,
        limit: usize,
        now_ms: i64,
        keys: Option<&[i64]>,
    ) -> RouteStateResult<Vec<crate::PrunedAdmission>> {
        let keys_json = keys.map(serde_json::to_string).transpose().map_err(err)?;
        self.command_sql(|conn: &Connection| {
            // Read reservation values, not the delete candidate set: two idle
            // reservations must not keep each other forever. Source evidence
            // goes only after the other started rows it succeeds have gone,
            // even when a batch limit leaves those rows for the next pass.
            let mut statement = conn.prepare(&admission_delete_sql(keys.is_some()))?;
            let mut values = vec![
                rusqlite::types::Value::Integer(before),
                rusqlite::types::Value::Integer(limit_param(limit)),
                rusqlite::types::Value::Integer(now_ms),
                rusqlite::types::Value::Integer(now_ms.saturating_sub(30 * 60 * 1_000)),
            ];
            if let Some(keys) = keys_json {
                values.push(rusqlite::types::Value::Text(keys));
            }
            let rows = statement.query_map(rusqlite::params_from_iter(values), |row| {
                Ok(crate::PrunedAdmission {
                    rowid: row.get(0)?,
                    principal: row.get(1)?,
                    admission_id: row.get(2)?,
                    conversation_hash: row.get(3)?,
                    provider: row.get(4)?,
                    account_id: row.get(5)?,
                    pin_id: row.get(6)?,
                    pin_generation: u64::try_from(row.get::<_, i64>(7)?).unwrap_or(0),
                    state: row.get(8)?,
                    charged: row.get::<_, i64>(9)? == 1,
                    committed_at: row.get(10)?,
                    started: row.get(11)?,
                })
            })?;
            rows.collect::<rusqlite::Result<Vec<_>>>()
        })
        .map_err(err)
    }

    /// Recheck planned keys on the writer before deleting their generations.
    /// A selection may have refreshed the lease or added a reference after the
    /// reader planned the key. Return only keys actually deleted so the module's
    /// in-memory `AccountState.admissions` removes exactly the same rows.
    #[allow(clippy::type_complexity)]
    pub fn delete_account_affinities_returning(
        &self,
        keys: &[AffinityRetentionKey],
        before: i64,
        lease_before: i64,
    ) -> RouteStateResult<(AffinityRetentionBatch, Vec<AffinityRetentionKey>)> {
        #[cfg(any(test, feature = "test-support"))]
        let _writer_entry = crate::writer_entry_trace::enter(
            "account_tx::retention::delete_account_affinities_returning",
        );
        self.command_sql(|tx: &Connection| {
            let holds = crate::history::hold_source(tx)?;
            let mut eligible = tx.prepare(&format!(
                "SELECT EXISTS(SELECT 1 FROM account_affinity f \
                 WHERE f.principal=?1 AND f.conversation_hash=?2 AND f.provider=?3 \
                   AND f.expires_at<?4 AND COALESCE(f.lease_valid_until,0)<=?5 \
                   AND {})", AFFINITY_UNREFERENCED.replace("{holds}", &holds)
            ))?;
            let mut delete_pins = tx.prepare(
                "DELETE FROM account_pin WHERE principal=?1 AND conversation_hash=?2 AND provider=?3"
            )?;
            let mut delete_affinity = tx.prepare(
                "DELETE FROM account_affinity WHERE principal=?1 AND conversation_hash=?2 AND provider=?3"
            )?;
            let mut batch = AffinityRetentionBatch::default();
            let mut deleted = Vec::new();
            for (principal, hash, provider) in keys {
                if !eligible.query_row(params![principal,hash,provider,before,lease_before], |row| row.get::<_,bool>(0))? {
                    continue;
                }
                batch.pins += delete_pins.execute(params![principal,hash,provider])?;
                batch.affinities += delete_affinity.execute(params![principal,hash,provider])?;
                deleted.push((principal.clone(),hash.clone(),provider.clone()));
            }
            Ok((batch, deleted))
        }).map_err(err)
    }

    /// Return deleted IDs so the writer can remove the same evidence from its in-memory state.
    pub fn prune_account_observations_returning(
        &self,
        received_before: i64,
        limit: usize,
    ) -> RouteStateResult<Vec<String>> {
        #[cfg(any(test, feature = "test-support"))]
        let _writer_entry = crate::writer_entry_trace::enter(
            "account_tx::retention::prune_account_observations_returning",
        );
        let trusted = run_evidence::trusted_signed_out();
        let keeps_evidence = run_evidence::run_keeps_evidence("o.principal", SIGNED_OUT_RUN);
        let report = run_evidence::admission_keeps_billing_observation("a");
        let run_only_report = crate::account_selection::run_evidence::run_only_billing_report();
        self.command_sql(|conn: &Connection| {
                let mut statement = conn.prepare(
                    &format!("DELETE FROM account_observation WHERE rowid IN ( \
                       SELECT o.rowid FROM account_observation o \
                         INDEXED BY account_observation_by_received \
                       WHERE received_at < ?1 \
                         AND NOT EXISTS (SELECT 1 FROM block b \
                           WHERE b.is_origin=1 AND b.kind IN ('account','principal') \
                             AND b.source_present=1 AND (b.cleared_by IS NULL OR b.cleared_by='kept') \
                              AND b.observation_id=o.observation_id) \
                          AND NOT (kind='signed_out' AND bound=1 AND EXISTS ( \
                            SELECT 1 FROM account_admission a \
                             WHERE a.principal=o.principal \
                               AND a.admission_id=o.admission_id \
                              AND a.state IN ('reserved','started','expired'))) \
                           AND NOT ({trusted} AND {keeps_evidence}) \
                           AND NOT (kind='credential_refused' AND bound=1 AND EXISTS ( \
                             SELECT 1 FROM account_admission a \
                             WHERE a.principal=o.principal AND a.admission_id=o.admission_id \
                               AND {report})) \
                          AND ({run_only_report}) IS NOT TRUE \
                          AND NOT EXISTS (SELECT 1 FROM json_each(CASE WHEN kind='transient_backoff' \
                            AND bound=1 AND json_valid(effects_json) THEN effects_json ELSE '[]' END) e \
                            WHERE json_extract(e.value,'$.effect')='transient_backoff' \
                            AND json_extract(e.value,'$.retry_at_ms')>?1) \
                         ORDER BY received_at LIMIT ?2) RETURNING observation_id"),
                )?;
                let rows = statement.query_map(
                    params![received_before, limit_param(limit)],
                    |row| row.get(0),
                )?;
                rows.collect()
            })
            .map_err(err)
    }

    pub fn prune_observation_events(
        &self,
        received_before: i64,
        limit: usize,
    ) -> RouteStateResult<usize> {
        #[cfg(any(test, feature = "test-support"))]
        let _writer_entry =
            crate::writer_entry_trace::enter("account_tx::retention::prune_observation_events");
        self.command_sql(|conn: &Connection| {
            conn.execute(
                "DELETE FROM account_observation_event WHERE rowid IN ( \
                       SELECT rowid FROM account_observation_event \
                         INDEXED BY account_observation_event_by_received \
                       WHERE received_at < ?1 ORDER BY received_at LIMIT ?2)",
                params![received_before, limit_param(limit)],
            )
        })
        .map_err(err)
    }

    pub fn prune_pool_key_history(&self, before: i64, limit: usize) -> RouteStateResult<usize> {
        #[cfg(any(test, feature = "test-support"))]
        let _writer_entry =
            crate::writer_entry_trace::enter("account_tx::retention::prune_pool_key_history");
        self.retention_write(|tx| {
            let leases = tx.execute(POOL_LEASE_PRUNE_SQL, params![before, limit_param(limit)])?;
            let remaining = limit.saturating_sub(leases);
            if remaining == 0 {
                return Ok(leases);
            }
            let sessions = tx.execute(
                POOL_SESSION_PRUNE_SQL,
                params![before, limit_param(remaining)],
            )?;
            Ok(leases + sessions)
        })
    }

    fn retention_write<T>(
        &self,
        batch: impl FnOnce(&Connection) -> rusqlite::Result<T>,
    ) -> RouteStateResult<T> {
        self.command_sql(batch).map_err(err)
    }

    pub fn prune_v1_decisions(
        &self,
        before: i64,
        keys: &[i64],
    ) -> RouteStateResult<V1DecisionRetentionBatch> {
        #[cfg(any(test, feature = "test-support"))]
        let _writer_entry =
            crate::writer_entry_trace::enter("account_tx::retention::prune_v1_decisions");
        if keys.is_empty() {
            return Ok(V1DecisionRetentionBatch::default());
        }
        self.retention_write(|tx| {
            let ids = v1::Replay::decision_ids(tx, before, keys)?;
            let mut batch = V1DecisionRetentionBatch::default();
            let mut deliveries =
                tx.prepare("DELETE FROM routing_v1_report_delivery WHERE decision_id = ?1")?;
            let mut reports = tx.prepare("DELETE FROM routing_v1_report WHERE decision_id = ?1")?;
            let mut decisions =
                tx.prepare("DELETE FROM routing_v1_decision WHERE decision_id = ?1")?;
            for id in &ids {
                batch.deliveries += deliveries.execute([id])?;
                batch.reports += reports.execute([id])?;
                batch.decisions += decisions.execute([id])?;
            }
            Ok(batch)
        })
    }

    pub fn prune_v1_admissions(&self, before: i64, keys: &[i64]) -> RouteStateResult<usize> {
        #[cfg(any(test, feature = "test-support"))]
        let _writer_entry =
            crate::writer_entry_trace::enter("account_tx::retention::prune_v1_admissions");
        if keys.is_empty() {
            return Ok(0);
        }
        self.retention_write(|tx| v1::Replay::Admission.delete_keys(tx, before, keys))
    }

    pub fn prune_v1_affinities(&self, before: i64, limit: usize) -> RouteStateResult<usize> {
        #[cfg(any(test, feature = "test-support"))]
        let _writer_entry =
            crate::writer_entry_trace::enter("account_tx::retention::prune_v1_affinities");
        self.retention_write(|tx| {
            tx.execute(
                "DELETE FROM routing_v1_affinity WHERE rowid IN ( \
                   SELECT rowid FROM routing_v1_affinity INDEXED BY routing_v1_affinity_by_updated \
                   WHERE updated_at_ms < ?1 ORDER BY updated_at_ms LIMIT ?2)",
                params![before, limit_param(limit)],
            )
        })
    }

    /// Unkeyed continuation retention in one statement over the whole table.
    /// The module's retention plans on a reader and rechecks by key
    /// ([`Self::delete_account_continuations_returning`]); tests keep this
    /// form as the reference the keyed path must agree with.
    pub fn prune_account_continuations(
        &self,
        before: i64,
        limit: usize,
    ) -> RouteStateResult<usize> {
        #[cfg(any(test, feature = "test-support"))]
        let _writer_entry =
            crate::writer_entry_trace::enter("account_tx::retention::prune_account_continuations");
        self.prune_account_continuations_returning(before, limit)
            .map(|deleted| deleted.len())
    }

    /// Delete the planned continuation answers that are still due, returning
    /// each deleted row's identity so the module's in-memory continuation
    /// indexes can drop exactly those rows. Every key is rechecked here, since
    /// planning on a reader does not reserve rows.
    pub fn delete_account_continuations_returning(
        &self,
        before: i64,
        keys: &[i64],
    ) -> RouteStateResult<Vec<crate::PrunedContinuation>> {
        #[cfg(any(test, feature = "test-support"))]
        let _writer_entry = crate::writer_entry_trace::enter(
            "account_tx::retention::delete_account_continuations_returning",
        );
        let keys_json = serde_json::to_string(keys).map_err(err)?;
        self.retention_write(|tx| {
            let mut statement = tx.prepare(&format!(
                "DELETE FROM account_continue WHERE rowid IN ({}) RETURNING {PRUNED_CONTINUATION_COLUMNS}",
                continuation_candidates(true)
            ))?;
            let rows = statement.query_map(
                params![before, limit_param(keys.len()), keys_json],
                pruned_continuation,
            )?;
            rows.collect::<rusqlite::Result<Vec<_>>>()
        })
    }

    /// [`Self::prune_account_continuations`], returning each deleted row's
    /// identity.
    pub fn prune_account_continuations_returning(
        &self,
        before: i64,
        limit: usize,
    ) -> RouteStateResult<Vec<crate::PrunedContinuation>> {
        #[cfg(any(test, feature = "test-support"))]
        let _writer_entry = crate::writer_entry_trace::enter(
            "account_tx::retention::prune_account_continuations_returning",
        );
        self.retention_write(|tx| {
            let mut statement = tx.prepare(&format!(
                "DELETE FROM account_continue WHERE rowid IN ({}) RETURNING {PRUNED_CONTINUATION_COLUMNS}",
                continuation_candidates(false)
            ))?;
            let rows = statement.query_map(params![before, limit_param(limit)], pruned_continuation)?;
            rows.collect::<rusqlite::Result<Vec<_>>>()
        })
    }

    pub fn prune_retired_fence_origins(
        &self,
        before: i64,
        limit: usize,
    ) -> RouteStateResult<usize> {
        #[cfg(any(test, feature = "test-support"))]
        let _writer_entry =
            crate::writer_entry_trace::enter("account_tx::retention::prune_retired_fence_origins");
        self.retention_write(|tx| {
            // Never prune account block rows: even a cleared fence ID must
            // prevent replay. Delete other eligible rows in age-limited batches.
            let statements = [
                crate::block_storage::keyed_updates::retired_block_prune_sql(),
                crate::block_storage::keyed_updates::inactive_block_prune_sql(),
                "DELETE FROM retirement_tombstone WHERE rowid IN ( \
                   SELECT rowid FROM retirement_tombstone INDEXED BY retirement_tombstone_time \
                   WHERE retired_at < ?1 ORDER BY retired_at LIMIT ?2)"
                    .to_owned(),
            ];
            let mut deleted = 0;
            for sql in statements {
                let remaining = limit.saturating_sub(deleted);
                if remaining == 0 {
                    break;
                }
                deleted += tx.execute(&sql, params![before, limit_param(remaining)])?;
            }
            Ok(deleted)
        })
    }
}
