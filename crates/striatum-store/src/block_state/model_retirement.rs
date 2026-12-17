use rusqlite::{params, Connection};
use striatum_core::RouteStateResult;

/// A provider's retirement of a catalog route, independent of temporary fences.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
pub struct ModelRetirement {
    pub provider: String,
    pub model: String,
    pub observed_at_ms: i64,
    pub provider_code: String,
    pub status: Option<u16>,
    pub replacement: Option<String>,
}

/// A report's original answer survives removal of the block it may have created.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ModelRetirementReceipt {
    pub observation_id: String,
    pub bound: bool,
}

impl crate::AccountTx<'_> {
    pub fn record_model_retirement(
        &self,
        principal: &str,
        event_id: &str,
        receipt: &ModelRetirementReceipt,
        report: Option<&ModelRetirement>,
    ) -> RouteStateResult<bool> {
        #[cfg(any(test, feature = "test-support"))]
        let _writer_entry = crate::writer_entry_trace::enter(
            "account_tx::block_state::model_retirement::record_model_retirement",
        );
        self.pool_sql(|conn| {
            conn.execute(
                "INSERT INTO model_retired_event (principal,event_id,observation_id,bound) VALUES (?1,?2,?3,?4)",
                params![principal,event_id,receipt.observation_id,receipt.bound],
            )?;
            let Some(report) = report else { return Ok(false); };
            // A second report cannot change the evidence for an outstanding block.
            conn.execute(
                "INSERT INTO model_retired_block (provider,model,observed_at_ms,provider_code,status,replacement)
                 VALUES (?1,?2,?3,?4,?5,?6) ON CONFLICT(provider,model) DO NOTHING",
                params![report.provider,report.model,report.observed_at_ms,report.provider_code,report.status,report.replacement],
            ).map(|changed| changed != 0)
        })
    }
}

pub(crate) fn table_exists(conn: &Connection, table: &str) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name=?1)",
        [table],
        |row| row.get(0),
    )
}

pub(crate) fn clear_confirmed_retirements(
    conn: &Connection,
    facts: &[crate::FusiformFactUpdate],
) -> rusqlite::Result<()> {
    if !table_exists(conn, "model_retired_block")? {
        return Ok(());
    }
    // Omission alone does not stop a manual catalog override. An explicit
    // withdrawal, in contrast, is authoritative even for an overridden route.
    let withdrawn = facts
        .iter()
        .filter(|fact| !fact.present)
        .map(|fact| (&fact.provider_id, &fact.model_id))
        .collect::<Vec<_>>();
    let withdrawn = serde_json::to_string(&withdrawn)
        .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
    conn.execute(
        "DELETE FROM model_retired_block AS b WHERE EXISTS (
            SELECT 1 FROM model_facts AS f WHERE f.capacity_key=b.provider||'/'||b.model
              AND f.provider_id=b.provider AND f.model_id=b.model
              AND (f.upstream_status='deprecated' OR (f.fusiform_present=0 AND f.source!='override'))
         ) OR EXISTS (
            SELECT 1 FROM json_each(?1) AS w WHERE json_extract(w.value,'$[0]')=b.provider
              AND json_extract(w.value,'$[1]')=b.model
         )",
        [withdrawn],
    )?;
    Ok(())
}
