//! Durable source rows for run exclusions and independent billing reports.

use super::{
    state_rows::{collect, continuations_exist},
    *,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeSet;
use striatum_core::route_state_store::{RouteStateStoreError, StoreErrorKind};

pub(super) const BILLING_MARKER_MEMBER: &str = "routing_billing";
pub(crate) const CLOSE_STATES: &str = "('finished','released')";

/// Router-owned evidence stored next to a validated billing question.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BillingContinuationMarker {
    pub credential_id: String,
    /// This answer blocked the credential for all runs of the provider, not only this run.
    pub block_written: bool,
}

impl BillingContinuationMarker {
    pub(super) fn question_account<'a>(
        &self,
        question: &'a Value,
        run: &str,
        admission: &str,
    ) -> Option<&'a str> {
        let exhausted = &question["exhausted"];
        if self.credential_id.is_empty()
            || question["run_id"].as_str() != Some(run)
            || question["admission_id"].as_str() != Some(admission)
            || exhausted["limit_window"] != "billing_exhausted"
            || exhausted["credential_id"].as_str() != Some(&self.credential_id)
        {
            return None;
        }
        exhausted["account"].as_str().filter(|id| !id.is_empty())
    }
}

/// One marker per committed answer. A repeated refusal adds a row rather than
/// replacing an earlier answer's evidence, including whether it wrote the block.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BillingContinuationRow {
    pub rowid: i64,
    pub principal: String,
    pub selection_id: String,
    pub run_id: String,
    pub admission_id: String,
    pub exhausted_account: String,
    pub marker: BillingContinuationMarker,
}

/// A sign-in exclusion established by a continuation, not a runner claim.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TrustedSignedOutObservationRow {
    pub observation_id: String,
    pub principal: String,
    pub admission_id: String,
    pub run_id: String,
    pub credential_id: String,
}

/// A runner's billing refusal report bound to an admission. It can stop a retry
/// from renewing the provider's credential block, but cannot exclude a key just for this run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BillingRefusalObservationRow {
    pub observation_id: String,
    pub principal: String,
    pub admission_id: String,
    pub run_id: String,
    pub credential_id: String,
}

/// A bound report whose reserved admission does not yet have a run binding.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreStartBillingRefusalRow {
    pub observation_id: String,
    pub principal: String,
    pub admission_id: String,
    pub reported_run: Option<String>,
    pub credential_id: Option<String>,
}

/// A router-confirmed billing report for a run, not bound to any admission.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunOnlyBillingRefusalObservationRow {
    pub observation_id: String,
    pub principal: String,
    pub run_id: String,
    pub credential_id: String,
}

/// Durable evidence used to rebuild the run and refusal indexes at startup.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AdmissionRunEvidenceRows {
    /// Validated billing evidence, including answers that never made an offer.
    pub billing_continuations: Vec<BillingContinuationRow>,
    /// Router-written sign-in evidence of runs that still have a started admission.
    pub trusted_signed_out: Vec<TrustedSignedOutObservationRow>,
    /// Billing reports not already resolved by an exact block-writing marker.
    /// A closed source still counts if it has a matching exclusion-only marker
    /// and another admission of the run remains started.
    pub billing_refusals: Vec<BillingRefusalObservationRow>,
    /// Admission-less reports following a billing marker that only excluded the key for this run.
    pub run_only_billing_refusals: Vec<RunOnlyBillingRefusalObservationRow>,
    pub pre_start_billing_refusals: Vec<PreStartBillingRefusalRow>,
}

impl AdmissionRunEvidenceRows {
    /// Read all evidence alongside the admission-group load, in the same startup transaction.
    pub fn load(tx: &AccountTx<'_>) -> RouteStateResult<Self> {
        Self::load_scoped(tx, None)
    }

    /// Also load retained observations that may become visible on a later start.
    /// Each query is driven by open admissions or a sparse evidence index.
    pub fn load_for_mirror(tx: &AccountTx<'_>) -> RouteStateResult<Self> {
        Self::load_scoped(tx, Some(PRE_START_BILLING_REFUSALS_SQL))
    }

    /// Keep the mirror's predicates when a fixture deliberately drops the open-admission index.
    #[cfg(any(test, feature = "test-support"))]
    pub fn load_for_mirror_without_open_index_for_test(
        tx: &AccountTx<'_>,
    ) -> RouteStateResult<Self> {
        let sql =
            PRE_START_BILLING_REFUSALS_SQL.replacen(" INDEXED BY account_admission_open", "", 1);
        Self::load_scoped(tx, Some(&sql))
    }

    fn load_scoped(tx: &AccountTx<'_>, pre_start_sql: Option<&str>) -> RouteStateResult<Self> {
        let conn = tx.conn;
        let include_dormant = pre_start_sql.is_some();
        let billing_continuations = if continuations_exist(conn).map_err(err)? {
            load_billing_continuations(conn)?
        } else {
            Vec::new()
        };
        let trusted_signed_out = load_trusted_signed_out(conn, include_dormant).map_err(err)?;
        let billing_refusals =
            load_billing_refusals(conn, &billing_continuations, include_dormant).map_err(err)?;
        let run_only_billing_refusals =
            load_run_only_billing_refusals(conn, include_dormant).map_err(err)?;
        let pre_start_billing_refusals = if let Some(sql) = pre_start_sql {
            load_pre_start_billing_refusals(conn, sql).map_err(err)?
        } else {
            Vec::new()
        };
        Ok(Self {
            billing_continuations,
            trusted_signed_out,
            billing_refusals,
            run_only_billing_refusals,
            pre_start_billing_refusals,
        })
    }
}

// Select any marker value, including null. If the enclosing JSON is broken,
// the writer's compact member spelling still identifies a marked row.
pub(crate) const HAS_BILLING_MARKER: &str = "CASE WHEN json_valid(request_json)
          THEN json_type(request_json,'$.routing_billing') IS NOT NULL
          ELSE instr(request_json, '\"routing_billing\":') > 0 END";

fn load_billing_continuations(conn: &Connection) -> RouteStateResult<Vec<BillingContinuationRow>> {
    let mut statement = conn
        .prepare(&format!(
            "SELECT rowid, principal, selection_id, run_id, admission_id, request_json
             FROM account_continue WHERE {HAS_BILLING_MARKER}"
        ))
        .map_err(err)?;
    let mut rows = statement.query([]).map_err(err)?;
    let mut marked = Vec::new();
    while let Some(row) = rows.next().map_err(err)? {
        let rowid: i64 = row.get(0).map_err(err)?;
        let principal: String = row.get(1).map_err(err)?;
        let selection_id: String = row.get(2).map_err(err)?;
        let run_id: String = row.get(3).map_err(err)?;
        let admission_id: String = row.get(4).map_err(err)?;
        let body: String = row.get(5).map_err(err)?;
        let damaged = |detail| {
            RouteStateStoreError::new(StoreErrorKind::Damaged,
            format!("account_continue row {rowid} (principal {principal}, selection {selection_id}): {detail}"))
        };
        let question: Value = serde_json::from_str(&body)
            .map_err(|_| damaged("unreadable question with a billing marker"))?;
        let marker = BillingContinuationMarker::deserialize(&question[BILLING_MARKER_MEMBER])
            .map_err(|_| damaged("malformed billing marker"))?;
        let exhausted_account = marker
            .question_account(&question, &run_id, &admission_id)
            .ok_or_else(|| damaged("billing marker does not match the stored question or row"))?
            .to_owned();
        marked.push(BillingContinuationRow {
            rowid,
            principal,
            selection_id,
            run_id,
            admission_id,
            exhausted_account,
            marker,
        });
    }
    Ok(marked)
}

// Select rowids through the sparse signed-out index before reading the bodies.
// The observation can outlive its own admission, so any of the run's started
// admissions can keep the evidence open.
pub(crate) const SIGNED_OUT_RUN: &str =
    "CASE WHEN json_valid(o.observation_json) THEN json_extract(o.observation_json,'$.run_id') END";
pub(crate) const SIGNED_OUT_FENCE: &str =
    "(SELECT 1 FROM json_each(CASE WHEN json_valid(o.effects_json) THEN
                            CASE WHEN json_type(o.effects_json) = 'array' THEN o.effects_json END END)
      WHERE CASE WHEN json_each.type = 'object' THEN json_extract(json_each.value,'$.effect') END = 'signed_out_fence'
      LIMIT 1) IS 1";

fn trusted_signed_out_sql() -> String {
    trust_query(&format!(
        "AND EXISTS (SELECT 1 FROM account_admission a
                    WHERE a.state = 'started' AND a.principal = o.principal
                      AND a.run_id = {SIGNED_OUT_RUN})"
    ))
}

fn trust_query(scope: &str) -> String {
    format!(
        "SELECT o.observation_id, o.principal, o.admission_id, o.observation_json
         FROM account_observation o
         WHERE o.rowid IN (SELECT rowid FROM account_observation
                           WHERE kind = 'signed_out' AND bound = 1 AND admission_id IS NOT NULL)
           AND {SIGNED_OUT_FENCE} {scope}"
    )
}

fn load_trusted_signed_out(
    conn: &Connection,
    include_dormant: bool,
) -> rusqlite::Result<Vec<TrustedSignedOutObservationRow>> {
    let sql = if include_dormant {
        trust_query("")
    } else {
        trusted_signed_out_sql()
    };
    let rows = collect(conn, &sql, [], |row| {
        let body: String = row.get(3)?;
        let Ok(body) = serde_json::from_str::<Value>(&body) else {
            return Ok(None);
        };
        let (Some(run), Some(credential)) = (
            body["run_id"].as_str(),
            body["exhausted"]["credential_id"].as_str(),
        ) else {
            return Ok(None);
        };
        Ok(Some(TrustedSignedOutObservationRow {
            observation_id: row.get(0)?,
            principal: row.get(1)?,
            admission_id: row.get(2)?,
            run_id: run.to_owned(),
            credential_id: credential.to_owned(),
        }))
    })?;
    Ok(rows.into_iter().flatten().collect())
}

// Drive the join from started admissions instead of scanning observation
// history. Require a binding so reports can't attach to a later admission.
const BILLING_REFUSALS_SQL: &str = "SELECT o.observation_id, a.principal, a.admission_id, a.run_id,
           a.credential_id, o.observation_json
     FROM account_admission a CROSS JOIN account_observation o
       ON o.principal = a.principal AND o.admission_id = a.admission_id
     WHERE a.state = 'started' AND a.run_id IS NOT NULL
       AND o.admission_id IS NOT NULL AND o.kind = 'credential_refused' AND o.bound = 1";

// For closed sources, start with open runs and seek only marked admissions.
// Distinct run and marker keys prevent duplicate replay when several admissions
// are started or when the same exclusion was recorded on multiple selections.
#[cfg(test)]
fn closed_billing_refusals_sql() -> String {
    closed_billing_refusals_query(false)
}

fn closed_billing_refusals_query(include_dormant: bool) -> String {
    let question = "CASE WHEN json_valid(m.request_json) THEN m.request_json END";
    let report = "CASE WHEN json_valid(o.observation_json) THEN o.observation_json END";
    let (runs, markers, scope) = if include_dormant {
        ("", "account_continue m", "")
    } else {
        (
            "started_runs AS MATERIALIZED (
           SELECT DISTINCT principal, run_id FROM account_admission
           INDEXED BY account_admission_started_by_run
           WHERE state='started' AND run_id IS NOT NULL
         ),",
            "started_runs s CROSS JOIN account_continue m",
            "m.principal=s.principal AND m.run_id=s.run_id AND",
        )
    };
    format!(
        "WITH {runs} exclusions AS MATERIALIZED (
           SELECT DISTINCT m.principal, m.run_id, m.admission_id,
                  json_extract({question},'$.routing_billing.credential_id') AS credential_id
            FROM {markers} INDEXED BY account_continue_billing_by_run
            WHERE {scope} {HAS_BILLING_MARKER}
             AND json_type({question},'$.routing_billing.block_written')='false'
         )
         SELECT o.observation_id, a.principal, a.admission_id, a.run_id, a.credential_id, o.observation_json
         FROM exclusions e CROSS JOIN account_admission a
           ON a.principal=e.principal AND a.admission_id=e.admission_id AND a.run_id=e.run_id
         CROSS JOIN account_observation o INDEXED BY account_observation_by_admission
           ON o.principal=a.principal AND o.admission_id=a.admission_id
         WHERE a.state IN {CLOSE_STATES} AND a.started_at IS NOT NULL
           AND o.admission_id IS NOT NULL AND o.kind='credential_refused' AND o.bound=1
           AND e.credential_id=COALESCE(json_extract({report},'$.credential_id'), a.credential_id)"
    )
}

fn load_billing_refusals(
    conn: &Connection,
    markers: &[BillingContinuationRow],
    include_dormant: bool,
) -> rusqlite::Result<Vec<BillingRefusalObservationRow>> {
    let covered: BTreeSet<_> = markers
        .iter()
        .filter(|row| row.marker.block_written)
        .map(|row| {
            (
                row.principal.as_str(),
                row.run_id.as_str(),
                row.admission_id.as_str(),
                row.marker.credential_id.as_str(),
            )
        })
        .collect();
    // The marker load already validated the questions used by the closed-source query.
    let parse = |row: &rusqlite::Row<'_>| {
        let body: String = row.get(5)?;
        let Ok(body) = serde_json::from_str::<Value>(&body) else {
            return Ok(None);
        };
        if body["provider_code"] != "billing_exhausted" {
            return Ok(None);
        }
        let run_id: String = row.get(3)?;
        if !body["run_id"].is_null() && body["run_id"].as_str() != Some(run_id.as_str()) {
            return Ok(None);
        }
        let credential_id: String = match &body["credential_id"] {
            Value::Null => row.get(4)?,
            Value::String(id) => id.clone(),
            _ => return Ok(None),
        };
        let principal: String = row.get(1)?;
        let admission_id: String = row.get(2)?;
        if covered.contains(&(
            principal.as_str(),
            run_id.as_str(),
            admission_id.as_str(),
            credential_id.as_str(),
        )) {
            return Ok(None);
        }
        Ok(Some(BillingRefusalObservationRow {
            observation_id: row.get(0)?,
            principal,
            admission_id,
            run_id,
            credential_id,
        }))
    };
    let mut rows = collect(conn, BILLING_REFUSALS_SQL, [], parse)?;
    if markers.iter().any(|row| !row.marker.block_written) {
        rows.extend(collect(
            conn,
            &closed_billing_refusals_query(include_dormant),
            [],
            parse,
        )?);
    }
    Ok(rows.into_iter().flatten().collect())
}

// Even if old observations for the same principal remain in the journal, only
// those bound to an admission that can still start need deferred resolution.
const PRE_START_BILLING_REFUSALS_SQL: &str = "SELECT o.observation_id, a.principal, a.admission_id,
           o.observation_json
     FROM account_admission a INDEXED BY account_admission_open
     CROSS JOIN account_observation o INDEXED BY account_observation_by_admission
       ON o.principal = a.principal AND o.admission_id = a.admission_id
     WHERE a.state IN ('reserved', 'started', 'expired') AND a.state IN ('reserved', 'expired')
       AND o.admission_id IS NOT NULL AND o.kind = 'credential_refused' AND o.bound = 1";

fn load_pre_start_billing_refusals(
    conn: &Connection,
    sql: &str,
) -> rusqlite::Result<Vec<PreStartBillingRefusalRow>> {
    let rows = collect(conn, sql, [], |row| {
        let body: String = row.get(3)?;
        let Ok(body) = serde_json::from_str::<Value>(&body) else {
            return Ok(None);
        };
        if body["provider_code"] != "billing_exhausted" {
            return Ok(None);
        }
        let run = &body["run_id"];
        let credential = &body["credential_id"];
        if !(run.is_null() || run.is_string()) || !(credential.is_null() || credential.is_string())
        {
            return Ok(None);
        }
        Ok(Some(PreStartBillingRefusalRow {
            observation_id: row.get(0)?,
            principal: row.get(1)?,
            admission_id: row.get(2)?,
            reported_run: run.as_str().map(str::to_owned),
            credential_id: credential.as_str().map(str::to_owned),
        }))
    })?;
    Ok(rows.into_iter().flatten().collect())
}

// Match the partial index in migration 120. The flag is not accepted from the
// observation body: only the router can attest that a report followed a marker.
const MARKED_RUN_ONLY_BILLING_REPORT: &str = "o.kind = 'credential_refused' AND o.bound = 0
    AND o.admission_id IS NULL AND o.run_only_billing_refusal IS 1";
const RUN_ONLY_BODY: &str = "CASE WHEN json_valid(o.observation_json) THEN o.observation_json END";
const RUN_ONLY_RUN: &str = "json_extract(CASE WHEN json_valid(o.observation_json)
    THEN o.observation_json END,'$.run_id')";
const RUN_ONLY_KEY: &str = "json_extract(CASE WHEN json_valid(o.observation_json)
    THEN o.observation_json END,'$.credential_id')";

fn run_only_billing_marker(block_written: &str) -> String {
    let question = "CASE WHEN json_valid(m.request_json) THEN m.request_json END";
    format!(
        "EXISTS (SELECT 1 FROM account_continue m INDEXED BY account_continue_billing_by_run
                 WHERE m.principal=o.principal AND m.run_id={RUN_ONLY_RUN} AND {HAS_BILLING_MARKER}
                   AND json_type({question},'$.routing_billing.block_written')='{block_written}'
                   AND json_extract({question},'$.routing_billing.credential_id')={RUN_ONLY_KEY}
                   AND json_extract({question},'$.run_id')=+m.run_id
                   AND json_extract({question},'$.admission_id')=+m.admission_id
                   AND json_extract({question},'$.exhausted.limit_window')='billing_exhausted'
                   AND json_type({question},'$.exhausted.account')='text'
                   AND json_extract({question},'$.exhausted.account')<>''
                   AND json_extract({question},'$.exhausted.credential_id')={RUN_ONLY_KEY})"
    )
}

/// Startup and pruning must agree on which reports can still restore a refusal.
/// A true marker for the same run and key already records the global block.
pub(crate) fn run_only_billing_report() -> String {
    run_only_billing_report_scoped(false)
}

fn run_only_billing_report_scoped(include_dormant: bool) -> String {
    let false_marker = run_only_billing_marker("false");
    let true_marker = run_only_billing_marker("true");
    let scope = if include_dormant {
        String::new()
    } else {
        format!("AND EXISTS (SELECT 1 FROM account_admission a
                    WHERE a.state='started' AND a.principal=o.principal AND a.run_id={RUN_ONLY_RUN})")
    };
    format!(
        "{MARKED_RUN_ONLY_BILLING_REPORT}
         AND json_extract({RUN_ONLY_BODY},'$.provider_code')='billing_exhausted'
         AND COALESCE(json_type({RUN_ONLY_BODY},'$.admission_id'),'null')='null'
         AND json_type({RUN_ONLY_BODY},'$.run_id')='text' AND {RUN_ONLY_RUN}<>''
         AND json_type({RUN_ONLY_BODY},'$.credential_id')='text' AND {RUN_ONLY_KEY}<>''
         {scope}
         AND {false_marker} AND NOT {true_marker}"
    )
}

#[cfg(test)]
fn run_only_billing_refusals_sql() -> String {
    run_only_billing_refusals_query(false)
}

fn run_only_billing_refusals_query(include_dormant: bool) -> String {
    let report = run_only_billing_report_scoped(include_dormant);
    format!(
        "SELECT o.observation_id, o.principal, {RUN_ONLY_RUN}, {RUN_ONLY_KEY}
         FROM account_observation o INDEXED BY account_observation_run_only_billing_refusal
         WHERE {report}"
    )
}

fn load_run_only_billing_refusals(
    conn: &Connection,
    include_dormant: bool,
) -> rusqlite::Result<Vec<RunOnlyBillingRefusalObservationRow>> {
    collect(
        conn,
        &run_only_billing_refusals_query(include_dormant),
        [],
        |row| {
            Ok(RunOnlyBillingRefusalObservationRow {
                observation_id: row.get(0)?,
                principal: row.get(1)?,
                run_id: row.get(2)?,
                credential_id: row.get(3)?,
            })
        },
    )
}

#[cfg(test)]
#[path = "run_evidence_tests.rs"]
mod tests;
