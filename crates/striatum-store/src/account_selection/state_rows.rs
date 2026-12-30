//! Raw rows the module's in-memory admission state is built from. The store
//! only reads and returns them; the module derives every index itself. The
//! loader queries run inside the writer's single deferred load transaction;
//! the keyed rechecks run inside a pruning command's write transaction.

use super::*;

/// One admission row that is still open (`reserved`, `started` or
/// `expired`), with the probe-scope columns and its SQLite rowid.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AdmissionStateRow {
    pub row: AccountAdmissionRow,
    pub input_size_class: Option<u32>,
    pub model_decision_id: Option<String>,
    pub rowid: i64,
    pub decision_context: Option<String>,
    pub normalized_request: Option<String>,
}

#[derive(Debug, Clone)]
pub struct AdmissionReplayRow {
    pub row: AccountAdmissionRow,
    /// The original decision was absent when the probe scope was recorded.
    pub original_without_model_decision: bool,
    pub original_model_decision_id: Option<String>,
}

/// The newest admission of one conversation, ordered exactly like
/// `parent_used_account`: `committed_at DESC, rowid DESC`, finished and
/// released rows included.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LatestAdmissionRow<Text = String, Hash = String> {
    pub principal: Text,
    pub conversation_hash: Hash,
    pub provider: Text,
    pub admission_id: String,
    pub committed_at: i64,
    pub rowid: i64,
    pub pin_id: String,
    pub pin_generation: u64,
    pub state: Text,
    pub admission_valid_until: i64,
    pub lease_valid_until: i64,
    pub account_id: Text,
}

/// The columns of one admission row that the derived indexes need. The
/// loader reads every admission once and the module derives the newest row
/// per conversation, the charged demand and the started rows on each
/// conversation's current pin from this single scan.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AdmissionScanRow {
    pub attached_renewal: bool,
    pub latest: LatestAdmissionRow,
    pub charged: bool,
    pub request_bytes: u64,
    pub started: bool,
}

/// Identity of the admission a continuation offer reserved, read from that
/// admission row in whatever state it is in.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReservationRef {
    pub rowid: i64,
    pub pin_id: String,
    pub account_id: String,
    pub credential_id: String,
}

/// One continuation row that carries an offer (decision, reservation and
/// deadline), without its request and answer bodies.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ContinuationStateRow {
    pub rowid: i64,
    pub principal: String,
    pub selection_id: String,
    pub run_id: String,
    pub admission_id: String,
    pub previous_decision_id: String,
    pub decision_id: String,
    pub reservation_id: String,
    pub valid_until_ms: i64,
    pub used_at_ms: Option<i64>,
    pub released_at_ms: Option<i64>,
    pub reservation: Option<ReservationRef>,
}

/// The row an offer leaves, independent of that row's lifecycle state or
/// the retention of routing/v1 request records.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ContinuationSourceRow {
    pub principal: String,
    pub selection_id: String,
    pub run_id: String,
    pub left_admission_id: String,
    pub provider: String,
    pub account_id: String,
    pub used_at_ms: Option<i64>,
}

/// An admission row a retention pass deleted, with the fields the derived
/// indexes are keyed by.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PrunedAdmission {
    pub rowid: i64,
    pub principal: String,
    pub admission_id: String,
    pub conversation_hash: String,
    pub provider: String,
    pub account_id: String,
    pub pin_id: String,
    pub pin_generation: u64,
    pub state: String,
    pub charged: bool,
    pub committed_at: i64,
    pub started: bool,
}

/// A continuation row a retention pass deleted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PrunedContinuation {
    pub rowid: i64,
    pub principal: String,
    pub selection_id: String,
    pub admission_id: String,
    pub run_id: String,
    pub previous_decision_id: String,
    pub decision_id: Option<String>,
    pub used: bool,
}

/// A bound `signed_out` observation: a run reported that one of its
/// credentials lost its sign-in. The state keeps the rows of open admissions;
/// the module reads the run and credential out of `observation_json`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SignedOutObservationRow {
    pub principal: String,
    pub admission_id: String,
    pub observation_json: String,
}

/// Every bound `signed_out` observation that names an admission. The inner
/// select repeats the predicate of the partial index
/// `account_observation_signed_out` and needs only columns the index holds,
/// so SQLite answers it from that index alone; the outer select then reads
/// just those rows by rowid. The load never reads the other observations.
pub const SIGNED_OUT_OBSERVATIONS_SQL: &str = "SELECT principal, admission_id, observation_json \
     FROM account_observation WHERE rowid IN (SELECT rowid FROM account_observation \
       WHERE kind = 'signed_out' AND bound = 1 AND admission_id IS NOT NULL)";

/// Everything the admission group's state loads, in loader order.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AdmissionGroupRows {
    pub open: Vec<AdmissionStateRow>,
    /// Every admission row, in no particular order.
    pub admissions: Vec<AdmissionScanRow>,
    pub affinities: Vec<AccountAffinityRow>,
    pub pin_generations: Vec<PinGenerationRow>,
    /// Offers that are neither used nor released.
    pub offers: Vec<ContinuationStateRow>,
    /// Every offer row whose original admission is still open, in rowid order.
    pub chains: Vec<ContinuationStateRow>,
    pub continuation_sources: Vec<ContinuationSourceRow>,
    /// Every bound `signed_out` observation that names an admission.
    pub signed_out: Vec<SignedOutObservationRow>,
}

/// A pin generation without the pin body, keyed by its conversation and provider.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PinGenerationRow {
    pub principal: String,
    pub conversation_hash: String,
    pub provider: String,
    pub generation: u64,
}

pub(crate) fn pin_generation_from_row(row: &Row<'_>) -> rusqlite::Result<PinGenerationRow> {
    Ok(PinGenerationRow {
        principal: row.get(0)?,
        conversation_hash: row.get(1)?,
        provider: row.get(2)?,
        generation: to_u64(row.get(3)?),
    })
}

// The unique (principal, conversation_hash, provider, pin_generation) index
// covers both the grouped load and the single-conversation retention recheck.
const PIN_GENERATIONS_SQL: &str =
    "SELECT principal, conversation_hash, provider, max(pin_generation) \
     FROM account_pin GROUP BY principal, conversation_hash, provider";
const HIGHEST_PIN_GENERATION_SQL: &str = "SELECT pin_generation FROM account_pin \
     WHERE principal=?1 AND conversation_hash=?2 AND provider=?3 \
     ORDER BY pin_generation DESC LIMIT 1";

const OPEN_STATES: &str = "('reserved', 'started', 'expired')";

const LATEST_COLUMNS: &str = "principal, conversation_hash, provider, admission_id, committed_at, \
     rowid, pin_id, pin_generation, state, admission_valid_until, lease_valid_until, account_id";

const NORMALIZED_REQUEST_SQL: &str = "(SELECT body_json FROM routing_v1_admission WHERE \
    principal = account_admission.principal AND admission_id = account_admission.admission_id)";

/// Every open admission with all its columns, in rowid order. The inner select
/// repeats the predicate of the partial index `account_admission_open` and needs
/// only what that index holds, so SQLite finds the rows there without reading a
/// closed admission. It sorts the few rowids rather than the wide rows, and the
/// outer select then reads the table in rowid order.
///
/// Neither load statement names its index with `INDEXED BY`. Reading everything
/// is still correct without the index, only slower, but a pinned statement fails
/// outright when the index is missing or no longer fits, and routing can't start
/// without this load. The plan tests below notice when SQLite stops using them.
fn open_admissions_sql(scope: &str, request: &str) -> String {
    let proof =
        admission_cost_proof_sql("account_admission.pin_id", "account_admission.decision_id");
    format!(
        "SELECT {ADMISSION_COLUMNS}, {scope}, rowid, \
         (SELECT context_json FROM account_decision WHERE decision_id = account_admission.decision_id), \
         {request}, {proof} FROM account_admission \
         WHERE rowid IN (SELECT rowid FROM account_admission WHERE state IN {OPEN_STATES}) \
         ORDER BY rowid"
    )
}

/// The narrow columns of every admission. The index `account_admission_history`
/// holds all of them, so SQLite reads that index and not the wide table. A
/// column added here without a new index that also holds it sends the load back
/// to the table.
fn admission_history_sql() -> String {
    format!(
        "SELECT {LATEST_COLUMNS}, charged, request_bytes, started_at IS NOT NULL \
         FROM account_admission"
    )
}

fn latest_from_row(row: &Row<'_>) -> rusqlite::Result<LatestAdmissionRow> {
    Ok(LatestAdmissionRow {
        principal: row.get(0)?,
        conversation_hash: row.get(1)?,
        provider: row.get(2)?,
        admission_id: row.get(3)?,
        committed_at: row.get(4)?,
        rowid: row.get(5)?,
        pin_id: row.get(6)?,
        pin_generation: to_u64(row.get(7)?),
        state: row.get(8)?,
        admission_valid_until: row.get(9)?,
        lease_valid_until: row.get(10)?,
        account_id: row.get(11)?,
    })
}

/// A continuation row that carries an offer. The load refuses a row with only
/// some of its decision, reservation and deadline (migration 088 cleared any
/// that existed), so a decision means a whole offer here, as in the SQL paths.
const OFFER_ROW: &str = "c.decision_id IS NOT NULL";

/// A continuation row with some but not all of its offer columns.
const PARTIAL_OFFER_ROW: &str = "NOT ((decision_id IS NULL AND reservation_id IS NULL \
     AND valid_until_ms IS NULL) OR (decision_id IS NOT NULL AND reservation_id IS NOT NULL \
     AND valid_until_ms IS NOT NULL))";

const CONTINUATION_COLUMNS: &str = "c.rowid, c.principal, c.selection_id, c.run_id, \
     c.admission_id, c.previous_decision_id, c.decision_id, c.reservation_id, c.valid_until_ms, \
     c.used_at_ms, c.released_at_ms, r.pin_id, r.account_id, r.credential_id, r.rowid";

fn continuation_from_row(row: &Row<'_>) -> rusqlite::Result<ContinuationStateRow> {
    let pin_id: Option<String> = row.get(11)?;
    Ok(ContinuationStateRow {
        rowid: row.get(0)?,
        principal: row.get(1)?,
        selection_id: row.get(2)?,
        run_id: row.get(3)?,
        admission_id: row.get(4)?,
        previous_decision_id: row.get(5)?,
        decision_id: row.get(6)?,
        reservation_id: row.get(7)?,
        valid_until_ms: row.get(8)?,
        used_at_ms: row.get(9)?,
        released_at_ms: row.get(10)?,
        reservation: match pin_id {
            Some(pin_id) => Some(ReservationRef {
                rowid: row.get(14)?,
                pin_id,
                account_id: row.get(12)?,
                credential_id: row.get(13)?,
            }),
            None => None,
        },
    })
}

pub(super) fn continuations_exist(conn: &Connection) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='account_continue')",
        [],
        |row| row.get(0),
    )
}

pub(super) fn collect<T>(
    conn: &Connection,
    sql: &str,
    params: impl rusqlite::Params,
    map: impl FnMut(&Row<'_>) -> rusqlite::Result<T>,
) -> rusqlite::Result<Vec<T>> {
    let mut statement = conn.prepare(sql)?;
    let rows = statement.query_map(params, map)?;
    rows.collect()
}

impl AccountTx<'_> {
    /// Rowid of the row the previous INSERT on this connection created. The
    /// admission and continuation indexes order by it exactly as SQL does.
    pub fn last_insert_rowid(&self) -> i64 {
        #[cfg(any(test, feature = "test-support"))]
        let _writer_entry = crate::writer_entry_trace::enter(
            "account_tx::account_selection::state_rows::last_insert_rowid",
        );
        self.conn.last_insert_rowid()
    }

    /// Load the admission group's rows. Live stores use the writer's read-only
    /// load transaction; a store copy opened without the live in-memory state
    /// (what-if and rehearsal tools) reads within its own transaction.
    pub fn load_admission_group(&self) -> RouteStateResult<AdmissionGroupRows> {
        #[cfg(any(test, feature = "test-support"))]
        let _writer_entry = crate::writer_entry_trace::enter(
            "account_tx::account_selection::state_rows::load_admission_group",
        );
        if continuations_exist(self.conn).map_err(err)? {
            let partial: Option<(i64, String, String)> = self
                .conn
                .query_row(
                    &format!(
                        "SELECT rowid, principal, selection_id FROM account_continue \
                         WHERE {PARTIAL_OFFER_ROW} ORDER BY rowid LIMIT 1"
                    ),
                    [],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )
                .optional()
                .map_err(err)?;
            if let Some((rowid, principal, selection)) = partial {
                return Err(err(format!(
                    "account_continue row {rowid} (principal {principal}, selection \
                     {selection}) has only some of decision_id, reservation_id and \
                     valid_until_ms; routing writes all three or none, so the account \
                     state refuses to load it"
                )));
            }
        }
        (|| -> rusqlite::Result<AdmissionGroupRows> {
            let conn = self.conn;
            // The probe-scope columns arrive with the fence-recheck schema.
            let scope = if crate::fence_rechecks::enabled(conn)? {
                "input_size_class, model_decision_id"
            } else {
                "NULL, NULL"
            };
            let request = if crate::block_state::model_retirement::table_exists(
                conn,
                "routing_v1_admission",
            )? {
                NORMALIZED_REQUEST_SQL
            } else {
                "NULL"
            };
            let open = collect(conn, &open_admissions_sql(scope, request), [], |row| {
                Ok(AdmissionStateRow {
                    row: admission_with_proof(row, row.as_ref().column_count() - 1)?,
                    input_size_class: row
                        .get::<_, Option<i64>>(ADMISSION_COLUMN_COUNT)?
                        .map(|size| u32::try_from(size).unwrap_or(u32::MAX)),
                    model_decision_id: row.get(ADMISSION_COLUMN_COUNT + 1)?,
                    rowid: row.get(ADMISSION_COLUMN_COUNT + 2)?,
                    decision_context: row.get(ADMISSION_COLUMN_COUNT + 3)?,
                    normalized_request: row.get(ADMISSION_COLUMN_COUNT + 4)?,
                })
            })?;
            let admissions = collect(conn, &admission_history_sql(), [], |row| {
                Ok(AdmissionScanRow {
                    attached_renewal: super::is_attached_renewal_bytes(row.get(13)?),
                    latest: latest_from_row(row)?,
                    charged: row.get::<_, i64>(12)? == 1,
                    request_bytes: super::admission_request_bytes(row.get(13)?),
                    started: row.get(14)?,
                })
            })?;
            let affinities = collect(
                conn,
                &format!("SELECT {AFFINITY_COLUMNS} FROM account_affinity"),
                [],
                affinity_from_row,
            )?;
            let pin_generations = collect(conn, PIN_GENERATIONS_SQL, [], pin_generation_from_row)?;
            let (offers, chains, continuation_sources) = if continuations_exist(conn)? {
                let offers = collect(
                    conn,
                    &format!(
                        "SELECT {CONTINUATION_COLUMNS} FROM account_continue c \
                         LEFT JOIN account_admission r \
                           ON r.principal = c.principal AND r.admission_id = c.reservation_id \
                         WHERE {OFFER_ROW} AND c.used_at_ms IS NULL \
                           AND c.released_at_ms IS NULL ORDER BY c.rowid"
                    ),
                    [],
                    continuation_from_row,
                )?;
                let chains = collect(
                    conn,
                    &format!(
                        "SELECT {CONTINUATION_COLUMNS} FROM account_continue c \
                         JOIN account_admission o \
                           ON o.principal = c.principal AND o.admission_id = c.admission_id \
                          AND o.state IN {OPEN_STATES} \
                         LEFT JOIN account_admission r \
                           ON r.principal = c.principal AND r.admission_id = c.reservation_id \
                         WHERE {OFFER_ROW} ORDER BY c.rowid"
                    ),
                    [],
                    continuation_from_row,
                )?;
                // A predecessor decision identifies another offer only within
                // the same admission and run. Otherwise the offer left its
                // original admission. Closed rows still supply this evidence.
                let continuation_sources = collect(
                    conn,
                    "SELECT c.principal, c.selection_id, c.run_id, l.admission_id,
                            l.provider, l.account_id, c.used_at_ms
                     FROM account_continue c
                     LEFT JOIN account_continue p
                       ON p.principal=c.principal AND p.admission_id=c.admission_id
                      AND p.run_id=c.run_id AND p.decision_id=c.previous_decision_id
                     JOIN account_admission l ON l.principal=c.principal
                      AND l.admission_id=COALESCE(p.reservation_id, c.admission_id)
                     WHERE c.decision_id IS NOT NULL
                       AND (c.used_at_ms IS NOT NULL OR c.released_at_ms IS NULL)",
                    [],
                    |row| {
                        Ok(ContinuationSourceRow {
                            principal: row.get(0)?,
                            selection_id: row.get(1)?,
                            run_id: row.get(2)?,
                            left_admission_id: row.get(3)?,
                            provider: row.get(4)?,
                            account_id: row.get(5)?,
                            used_at_ms: row.get(6)?,
                        })
                    },
                )?;
                (offers, chains, continuation_sources)
            } else {
                (Vec::new(), Vec::new(), Vec::new())
            };
            let signed_out = collect(conn, SIGNED_OUT_OBSERVATIONS_SQL, [], |row| {
                Ok(SignedOutObservationRow {
                    principal: row.get(0)?,
                    admission_id: row.get(1)?,
                    observation_json: row.get(2)?,
                })
            })?;
            Ok(AdmissionGroupRows {
                open,
                admissions,
                affinities,
                pin_generations,
                offers,
                chains,
                continuation_sources,
                signed_out,
            })
        })()
        .map_err(err)
    }

    /// Find the new high-water mark after retention removed the highest pin.
    /// A private database copy with no in-memory account state also uses this lookup.
    pub fn highest_pin_generation(
        &self,
        principal: &str,
        conversation_hash: &str,
        provider: &str,
    ) -> RouteStateResult<Option<u64>> {
        #[cfg(any(test, feature = "test-support"))]
        let _writer_entry = crate::writer_entry_trace::enter(
            "account_tx::account_selection::state_rows::highest_pin_generation",
        );
        self.conn
            .query_row(
                HIGHEST_PIN_GENERATION_SQL,
                params![principal, conversation_hash, provider],
                |row| Ok(to_u64(row.get(0)?)),
            )
            .optional()
            .map_err(err)
    }

    /// Maintenance recheck after retention deleted a conversation's newest
    /// admission: the next newest row, by the same order as the loader.
    pub fn latest_admission_for_conversation(
        &self,
        principal: &str,
        conversation_hash: &str,
        provider: &str,
        pin: Option<(&str, u64)>,
    ) -> RouteStateResult<Option<LatestAdmissionRow>> {
        #[cfg(any(test, feature = "test-support"))]
        let _writer_entry = crate::writer_entry_trace::enter(
            "account_tx::account_selection::state_rows::latest_admission_for_conversation",
        );
        if let Some((id, generation)) = pin {
            let attached = super::attached_renewal_sql("account_admission");
            return self.conn.query_row(
                &format!("SELECT {LATEST_COLUMNS} FROM account_admission INDEXED BY account_admission_by_pin
                 WHERE pin_id = ?1 AND pin_generation = ?2 AND principal = ?3 AND conversation_hash = ?4 AND provider = ?5 AND NOT ({attached})
                 ORDER BY committed_at DESC, rowid DESC LIMIT 1"),
                params![id, generation as i64, principal, conversation_hash, provider],
                latest_from_row,
            ).optional().map_err(err);
        }
        self.conn
            .query_row(
                &latest_admission_for_conversation_sql(),
                params![principal, conversation_hash, provider],
                latest_from_row,
            )
            .optional()
            .map_err(err)
    }

    /// Maintenance recheck after retention deleted an original admission's
    /// newest used continuation: the next newest used row, as
    /// `latest_used_continuation` orders them.
    pub fn latest_used_continuation_row(
        &self,
        principal: &str,
        admission_id: &str,
    ) -> RouteStateResult<Option<(i64, String)>> {
        #[cfg(any(test, feature = "test-support"))]
        let _writer_entry = crate::writer_entry_trace::enter(
            "account_tx::account_selection::state_rows::latest_used_continuation_row",
        );
        self.conn
            .query_row(
                LATEST_USED_CONTINUATION_SQL,
                params![principal, admission_id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .map_err(err)
    }
}

// Both run under the account writer for every conversation retention prunes,
// so each must be an indexed lookup (migration 91), never a principal scan.
fn latest_admission_for_conversation_sql() -> String {
    let attached = super::attached_renewal_sql("account_admission");
    let unstarted = super::unstarted_runner_provisional_sql();
    format!(
        "SELECT {LATEST_COLUMNS} FROM account_admission \
         WHERE principal = ?1 AND conversation_hash = ?2 AND provider = ?3 AND NOT ({attached}) AND NOT ({unstarted}) \
         ORDER BY committed_at DESC, rowid DESC LIMIT 1"
    )
}

const LATEST_USED_CONTINUATION_SQL: &str = "SELECT rowid, reservation_id FROM account_continue \
     WHERE principal = ?1 AND admission_id = ?2 AND used_at_ms IS NOT NULL \
     ORDER BY rowid DESC LIMIT 1";

#[cfg(test)]
mod load_tests;

#[cfg(test)]
mod lookup_plan_tests {
    use super::*;

    fn plan(sql: &str) -> Vec<String> {
        let scratch = cortexkit_test_support::ScratchDir::new("maintenance-lookup-plan");
        let store = SqliteRouteStateStore::open(&crate::dev_descriptor(
            "maintenance-lookup-plan",
            scratch.path().join("store.db").to_string_lossy(),
        ))
        .unwrap();
        store
            .with_writer_for_test(|conn| {
                let mut statement = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?;
                let count = statement.parameter_count();
                let rows = statement
                    .query_map(
                        rusqlite::params_from_iter(["p", "c", "x"].into_iter().cycle().take(count)),
                        |row| row.get::<_, String>(3),
                    )?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                Ok(rows)
            })
            .unwrap()
    }

    #[test]
    fn retention_conversation_recheck_uses_an_index_without_sorting() {
        let plan = plan(&latest_admission_for_conversation_sql());
        assert!(
            plan.iter()
                .any(|line| line.contains("account_admission_by_conversation")),
            "{plan:?}"
        );
        assert!(
            !plan.iter().any(|line| line.contains("TEMP B-TREE")),
            "{plan:?}"
        );
    }

    #[test]
    fn pin_generation_load_and_recheck_use_the_covering_index() {
        for (sql, access) in [
            (PIN_GENERATIONS_SQL, "SCAN"),
            (HIGHEST_PIN_GENERATION_SQL, "SEARCH"),
        ] {
            let plan = plan(sql);
            let expected =
                format!("{access} account_pin USING COVERING INDEX sqlite_autoindex_account_pin_2");
            assert!(
                matches!(plan.as_slice(), [line] if line.starts_with(&expected)),
                "{plan:?}"
            );
        }
    }

    #[test]
    fn retention_continuation_recheck_uses_an_index() {
        let plan = plan(LATEST_USED_CONTINUATION_SQL);
        assert!(
            plan.iter()
                .any(|line| line.contains("account_continue_by_admission")),
            "{plan:?}"
        );
    }

    #[test]
    fn fork_parent_and_closed_used_binding_lookups_never_scan() {
        for sql in [fork_parent_sql(), fork_used_binding_sql()] {
            let plan = plan(&sql);
            assert!(
                plan.iter()
                    .any(|line| line.contains("account_continue_by_admission")),
                "{plan:?}"
            );
            assert!(
                plan.iter()
                    .any(|line| line.contains("sqlite_autoindex_account_admission_1")),
                "{plan:?}"
            );
            assert!(
                !plan
                    .iter()
                    .any(|line| line.starts_with("SCAN ") || line.contains("TEMP B-TREE")),
                "{plan:?}"
            );
        }
    }
}

/// Marks the SQL text of a keyed-exception read. The module serves the
/// admission group from memory, which holds open admissions and open
/// continuation offers only; finished and released admissions and every
/// continuation's request and answer bodies stay in SQL. A request that names
/// one of those reads it by primary key, never by scan, and these reads are
/// counted apart from ordinary ones. The marker lets a statement trace tell
/// them apart.
pub const KEYED_EXCEPTION: &str = "/* keyed exception */";

static KEYED_EXCEPTION_READS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Count one keyed-exception read, whether the store or the module made it.
pub fn note_keyed_exception() {
    KEYED_EXCEPTION_READS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
}

/// Keyed-exception reads made by this process so far.
pub fn keyed_exception_reads() -> u64 {
    KEYED_EXCEPTION_READS.load(std::sync::atomic::Ordering::Relaxed)
}

fn admission_with_proof(row: &Row<'_>, at: usize) -> rusqlite::Result<AccountAdmissionRow> {
    let mut admission = admission_from_row(row)?;
    admission.replay_cost_fact = row.get(at)?;
    Ok(admission)
}

fn fork_parent_sql() -> String {
    format!(
        "SELECT {ADMISSION_COLUMNS}, EXISTS(SELECT 1 FROM account_continue c
        WHERE c.principal=?1 AND c.admission_id=?2 AND c.used_at_ms IS NOT NULL)
        FROM account_admission {KEYED_EXCEPTION} WHERE principal=?1 AND admission_id=?2"
    )
}

fn fork_used_binding_sql() -> String {
    format!(
        "SELECT {ADMISSION_COLUMNS} FROM account_admission {KEYED_EXCEPTION}
        WHERE principal=?1 AND admission_id=(SELECT reservation_id FROM account_continue
            WHERE principal=?1 AND admission_id=?2 AND used_at_ms IS NOT NULL
            ORDER BY rowid DESC LIMIT 1)"
    )
}

impl AccountTx<'_> {
    /// Fetch the parent admission and whether any of its `account_continue`
    /// rows has `used_at_ms` set, so a closed parent without a used continuation
    /// needs no second lookup.
    pub fn fork_parent_by_key(
        &self,
        principal: &str,
        id: &str,
    ) -> RouteStateResult<Option<(AccountAdmissionRow, bool)>> {
        #[cfg(any(test, feature = "test-support"))]
        let _writer_entry = crate::writer_entry_trace::enter(
            "account_tx::account_selection::state_rows::fork_parent_by_key",
        );
        self.conn
            .query_row(&fork_parent_sql(), params![principal, id], |row| {
                Ok((
                    admission_from_row(row)?,
                    row.get(row.as_ref().column_count() - 1)?,
                ))
            })
            .optional()
            .map_err(err)
    }

    /// Fetch the `account_admission` named by the parent's latest
    /// `account_continue.reservation_id` among rows with `used_at_ms` set.
    pub fn fork_used_binding_by_key(
        &self,
        principal: &str,
        id: &str,
    ) -> RouteStateResult<Option<AccountAdmissionRow>> {
        #[cfg(any(test, feature = "test-support"))]
        let _writer_entry = crate::writer_entry_trace::enter(
            "account_tx::account_selection::state_rows::fork_used_binding_by_key",
        );
        self.conn
            .query_row(
                &fork_used_binding_sql(),
                params![principal, id],
                admission_from_row,
            )
            .optional()
            .map_err(err)
    }
    /// Keyed exception: one admission by primary key, for a caller whose
    /// memory state does not hold it because it is closed or absent.
    pub fn admission_by_key(
        &self,
        principal: &str,
        admission_id: &str,
    ) -> RouteStateResult<Option<AccountAdmissionRow>> {
        #[cfg(any(test, feature = "test-support"))]
        let _writer_entry = crate::writer_entry_trace::enter(
            "account_tx::account_selection::state_rows::admission_by_key",
        );
        self.read_admission_by_key(principal, admission_id, "", admission_from_row)
    }

    pub fn admission_for_replay(
        &self,
        principal: &str,
        admission_id: &str,
    ) -> RouteStateResult<Option<AdmissionReplayRow>> {
        #[cfg(any(test, feature = "test-support"))]
        let _writer_entry = crate::writer_entry_trace::enter(
            "account_tx::account_selection::state_rows::admission_for_replay",
        );
        // The size class and model decision are written together. A NULL
        // decision alone cannot prove absence on a row with no recorded scope.
        let proof = format!(
            ", {}, (input_size_class IS NOT NULL AND model_decision_id IS NULL), model_decision_id",
            admission_cost_proof_sql("account_admission.pin_id", "account_admission.decision_id")
        );
        self.read_admission_by_key(principal, admission_id, &proof, |row| {
            Ok(AdmissionReplayRow {
                row: admission_with_proof(row, ADMISSION_COLUMN_COUNT)?,
                original_without_model_decision: row.get(ADMISSION_COLUMN_COUNT + 1)?,
                original_model_decision_id: row.get(ADMISSION_COLUMN_COUNT + 2)?,
            })
        })
    }

    fn read_admission_by_key<T>(
        &self,
        principal: &str,
        admission_id: &str,
        proof: &str,
        decode: impl FnOnce(&Row<'_>) -> rusqlite::Result<T>,
    ) -> RouteStateResult<Option<T>> {
        self.conn
            .query_row(
                &format!(
                    "SELECT {ADMISSION_COLUMNS}{proof} FROM account_admission {KEYED_EXCEPTION} \
                     WHERE principal = ?1 AND admission_id = ?2"
                ),
                params![principal, admission_id],
                decode,
            )
            .optional()
            .map_err(err)
    }

    /// Keyed exception: a continuation's stored request and answer, which the
    /// memory state never holds.
    pub fn continuation_by_key(
        &self,
        principal: &str,
        selection: &str,
    ) -> RouteStateResult<Option<crate::V1Recorded>> {
        #[cfg(any(test, feature = "test-support"))]
        let _writer_entry = crate::writer_entry_trace::enter(
            "account_tx::account_selection::state_rows::continuation_by_key",
        );
        self.conn
            .query_row(
                &format!(
                    "SELECT request_json, answer_json FROM account_continue {KEYED_EXCEPTION} \
                     WHERE principal = ?1 AND selection_id = ?2"
                ),
                params![principal, selection],
                |row| {
                    Ok(crate::V1Recorded {
                        body_json: row.get(0)?,
                        answer_json: row.get(1)?,
                    })
                },
            )
            .optional()
            .map_err(err)
    }

    /// Write the lifecycle columns of one admission exactly as the module's
    /// state computed them. Keyed by primary key and guarded by the state the
    /// row had, so a row the state misjudged is left alone and reported.
    pub fn set_admission_lifecycle(
        &self,
        row: &AccountAdmissionRow,
        from_state: &str,
    ) -> RouteStateResult<bool> {
        #[cfg(any(test, feature = "test-support"))]
        let _writer_entry = crate::writer_entry_trace::enter(
            "account_tx::account_selection::state_rows::set_admission_lifecycle",
        );
        self.conn
            .execute(
                "UPDATE account_admission SET state = ?3, run_id = ?4, started_at = ?5, \
                   started_late = ?6, released_at = ?7, finished_at = ?8, last_observed_at = ?10 \
                 WHERE principal = ?1 AND admission_id = ?2 AND state = ?9",
                params![
                    row.principal,
                    row.admission_id,
                    row.state,
                    row.run_id,
                    row.started_at,
                    i64::from(row.started_late),
                    row.released_at,
                    row.finished_at,
                    from_state,
                    row.last_observed_at,
                ],
            )
            .map(|changed| changed == 1)
            .map_err(err)
    }

    /// Persist a state-decided observation without reading the admission group.
    pub fn set_admission_last_observed(
        &self,
        principal: &str,
        admission: &str,
        previous: Option<i64>,
        at: i64,
    ) -> RouteStateResult<bool> {
        #[cfg(any(test, feature = "test-support"))]
        let _writer_entry = crate::writer_entry_trace::enter(
            "account_tx::account_selection::state_rows::set_admission_last_observed",
        );
        self.conn
            .execute(
                "UPDATE account_admission SET last_observed_at = ?3 \
             WHERE principal = ?1 AND admission_id = ?2 AND last_observed_at IS ?4",
                params![principal, admission, at, previous],
            )
            .map(|changed| changed == 1)
            .map_err(err)
    }

    /// Update the reply metadata without reading the admission back from SQL.
    pub fn set_admission_reply(
        &self,
        principal: &str,
        admission: &str,
        previous: &str,
        reply: &str,
    ) -> RouteStateResult<bool> {
        #[cfg(any(test, feature = "test-support"))]
        let _writer_entry = crate::writer_entry_trace::enter(
            "account_tx::account_selection::state_rows::set_admission_reply",
        );
        self.conn
            .execute(
                "UPDATE account_admission SET reply_json = ?4 \
                 WHERE principal = ?1 AND admission_id = ?2 AND reply_json = ?3",
                params![principal, admission, previous, reply],
            )
            .map(|changed| changed == 1)
            .map_err(err)
    }

    /// Advance the named admission and its started continuation reservations
    /// for commands without module state. Live commands compute those rows on
    /// their in-memory continuation chain and write by key.
    pub fn observe_admission(&self, row: &AccountAdmissionRow, at: i64) -> RouteStateResult<()> {
        #[cfg(any(test, feature = "test-support"))]
        let _writer_entry = crate::writer_entry_trace::enter(
            "account_tx::account_selection::state_rows::observe_admission",
        );
        self.conn
            .execute(
                "UPDATE account_admission SET last_observed_at = \
               MAX(COALESCE(last_observed_at, ?3), COALESCE(started_at, ?3), ?3) \
             WHERE principal = ?1 AND (admission_id = ?2 OR \
               (state = 'started' AND admission_id IN (SELECT reservation_id \
                FROM account_continue WHERE principal = ?1 AND admission_id = ?2)))",
                params![row.principal, row.admission_id, at],
            )
            .map(|_| ())
            .map_err(err)
    }

    /// End one conversation's lease at `at`, by primary key, only while the
    /// row still has the pin, generation and lease end the caller saw.
    /// Returns whether it did.
    pub fn set_affinity_lease_end(
        &self,
        conversation: &(String, String, String),
        pin: (&str, u64),
        previous: Option<i64>,
        at: i64,
    ) -> RouteStateResult<bool> {
        #[cfg(any(test, feature = "test-support"))]
        let _writer_entry = crate::writer_entry_trace::enter(
            "account_tx::account_selection::state_rows::set_affinity_lease_end",
        );
        self.conn
            .execute(
                "UPDATE account_affinity SET lease_valid_until = ?4 \
                 WHERE principal = ?1 AND conversation_hash = ?2 AND provider = ?3 \
                   AND pin_id = ?5 AND pin_generation = ?6 AND lease_valid_until IS ?7",
                params![
                    conversation.0,
                    conversation.1,
                    conversation.2,
                    at,
                    pin.0,
                    pin.1 as i64,
                    previous
                ],
            )
            .map(|changed| changed == 1)
            .map_err(err)
    }

    /// A closed admission and its success-proof metadata in one primary-key
    /// lookup. Open admissions supply these fields from the module's cache.
    pub fn admission_success_by_key(
        &self,
        principal: &str,
        id: &str,
    ) -> RouteStateResult<Option<AdmissionStateRow>> {
        #[cfg(any(test, feature = "test-support"))]
        let _writer_entry = crate::writer_entry_trace::enter(
            "account_tx::account_selection::state_rows::admission_success_by_key",
        );
        let scope = if crate::fence_rechecks::enabled(self.conn).map_err(err)? {
            "input_size_class,model_decision_id"
        } else {
            "NULL,NULL"
        };
        note_keyed_exception();
        self.conn
            .query_row(
                &format!(
                    "SELECT {ADMISSION_COLUMNS},{scope},rowid
            FROM account_admission {KEYED_EXCEPTION} WHERE principal=?1 AND admission_id=?2"
                ),
                params![principal, id],
                |row| {
                    Ok(AdmissionStateRow {
                        row: admission_from_row(row)?,
                        input_size_class: row
                            .get::<_, Option<i64>>(ADMISSION_COLUMN_COUNT)?
                            .map(|size| u32::try_from(size).unwrap_or(u32::MAX)),
                        model_decision_id: row.get(ADMISSION_COLUMN_COUNT + 1)?,
                        rowid: row.get(ADMISSION_COLUMN_COUNT + 2)?,
                        decision_context: None,
                        normalized_request: None,
                    })
                },
            )
            .optional()
            .map_err(err)
    }

    /// The admissions (at most two, enough to tell an ambiguous run) that a
    /// completed report's decision and run name, each with its probe size
    /// class. Keyed exception: the module's state holds only open admissions
    /// and a report usually arrives after its admission finished; the model
    /// decision id is indexed, so this never scans.
    pub fn admissions_for_run(
        &self,
        decision: &str,
        run: Option<&str>,
    ) -> RouteStateResult<
        Vec<(
            AccountAdmissionRow,
            Option<u32>,
            Option<striatum_core::RouteId>,
        )>,
    > {
        #[cfg(any(test, feature = "test-support"))]
        let _writer_entry = crate::writer_entry_trace::enter(
            "account_tx::account_selection::state_rows::admissions_for_run",
        );
        note_keyed_exception();
        collect(
            self.conn,
            &format!(
                "SELECT {ADMISSION_COLUMNS}, input_size_class,selected_route_key,selected_provider_id,selected_model_id
                 FROM account_admission {KEYED_EXCEPTION}
                 LEFT JOIN model_route_decisions d ON d.id=account_admission.model_decision_id
                 WHERE model_decision_id = ?1 AND run_id = ?2 LIMIT 2"
            ),
            params![decision, run],
            |row| {
                let admission = admission_from_row(row)?;
                let route = if admission.request_mode == "reassign" {
                    // A reassignment only confirms a capacity, not the original variant.
                    None
                } else {
                    crate::route_identity::RouteIdentity::selected_for_capacity(
                        row.get(ADMISSION_COLUMN_COUNT+1)?, row.get(ADMISSION_COLUMN_COUNT+2)?,
                        row.get(ADMISSION_COLUMN_COUNT+3)?,
                        striatum_core::CapacityId::from_parts(admission.provider.as_str(),admission.model.as_str()),
                    )
                };
                Ok((
                    admission,
                    row.get::<_, Option<i64>>(ADMISSION_COLUMN_COUNT)?
                        .map(|size| u32::try_from(size).unwrap_or(u32::MAX)),
                    route,
                ))
            },
        )
        .map_err(err)
    }

    /// Whether an admission is in one of `states`, without reading it: a
    /// primary-key UPDATE that leaves the row as it is and counts the match.
    /// The state uses it to confirm a transition it found not applicable, so
    /// the check writes nothing and reads no group data on the request path.
    pub fn admission_in_states(
        &self,
        principal: &str,
        admission_id: &str,
        states: &[String],
    ) -> RouteStateResult<bool> {
        #[cfg(any(test, feature = "test-support"))]
        let _writer_entry = crate::writer_entry_trace::enter(
            "account_tx::account_selection::state_rows::admission_in_states",
        );
        let list = states.iter().map(|_| "?").collect::<Vec<_>>().join(",");
        let mut values: Vec<&dyn rusqlite::ToSql> = vec![&principal, &admission_id];
        values.extend(states.iter().map(|state| state as &dyn rusqlite::ToSql));
        self.conn
            .execute(
                &format!(
                    "UPDATE account_admission SET state = state \
                     WHERE principal = ?1 AND admission_id = ?2 AND state IN ({list})"
                ),
                values.as_slice(),
            )
            .map(|changed| changed > 0)
            .map_err(err)
    }

    /// Mark one continuation offer used or released, by primary key. Returns
    /// whether it was still an open offer.
    pub fn settle_continuation_offer(
        &self,
        principal: &str,
        selection: &str,
        used_at: Option<i64>,
        released_at: Option<i64>,
    ) -> RouteStateResult<bool> {
        #[cfg(any(test, feature = "test-support"))]
        let _writer_entry = crate::writer_entry_trace::enter(
            "account_tx::account_selection::state_rows::settle_continuation_offer",
        );
        self.conn
            .execute(
                "UPDATE account_continue SET used_at_ms = COALESCE(?3, used_at_ms), \
                   released_at_ms = COALESCE(?4, released_at_ms) \
                 WHERE principal = ?1 AND selection_id = ?2 \
                   AND used_at_ms IS NULL AND released_at_ms IS NULL",
                params![principal, selection, used_at, released_at],
            )
            .map(|changed| changed == 1)
            .map_err(err)
    }
}
