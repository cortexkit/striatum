//! BlockState over consolidated `block` rows, compared with the schema-93
//! implementation before migration 094 switches production readers and writers.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use rusqlite::{Connection, OptionalExtension, Row};
use striatum_core::blocks::Block;

use super::{
    ModelRetirement, ModelRetirementReceipt, ProbeAuthorization, Shards, SuccessPool,
    BLOCK_TABLES as TABLES,
};
use crate::block_storage::{self, Meta, StoredBlock};
use crate::fence_rechecks::{self, FenceRecheck, LoadedBlocks, ViewOrigin};
use crate::sql_real::{SqlReal, SqlValue};
mod dry_run;
pub use dry_run::DryRunRepair;
mod retained_billing;

const MODEL_RETIRED_TABLE: usize = 8;
const MODEL_RETIRED_EVENT_TABLE: usize = 9;

#[cfg(feature = "test-support")]
static RECHECK_ROW_VISITS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

#[cfg(feature = "test-support")]
pub fn recheck_row_visits() -> u64 {
    RECHECK_ROW_VISITS.load(std::sync::atomic::Ordering::Relaxed)
}

#[cfg(feature = "test-support")]
thread_local! {
    static COUNT_RECHECK_ROWS: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

#[cfg(feature = "test-support")]
pub fn count_recheck_rows<T>(project: impl FnOnce() -> T) -> T {
    struct Restore(bool);
    impl Drop for Restore {
        fn drop(&mut self) {
            COUNT_RECHECK_ROWS.set(self.0);
        }
    }
    let _restore = Restore(COUNT_RECHECK_ROWS.replace(true));
    project()
}

fn count_recheck_row_visit() {
    #[cfg(feature = "test-support")]
    if COUNT_RECHECK_ROWS.get() {
        RECHECK_ROW_VISITS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct PoolTelemetry {
    provider: String,
    credential_id: String,
    last_used_at: SqlValue,
    latest_ordering_at: SqlValue,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct ProviderTelemetry {
    provider_key: String,
    quota_pressure: Option<SqlReal>,
    last_error: Option<String>,
}

impl ProviderTelemetry {
    fn provider_key(&self) -> &str {
        &self.provider_key
    }
    #[cfg(any(test, feature = "test-support"))]
    fn snapshot_row(&self) -> crate::route_snapshot::ProviderCooldownRow {
        crate::route_snapshot::ProviderCooldownRow {
            provider_key: self.provider_key.clone(),
            cooldown_until: None,
            quota_exhausted_until: None,
            quota_pressure: self.quota_pressure.map(SqlReal::as_f64),
            wall_class: None,
            last_error: self.last_error.clone(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct RouteTelemetry {
    identity: Option<crate::route_identity::RouteIdentity>,
    route_key: String,
    capacity_key: String,
    model_id: String,
    variant: Option<String>,
    quota_pressure: Option<SqlReal>,
    latency_ema_ms: Option<SqlReal>,
    success_ema: Option<SqlReal>,
    last_error: Option<String>,
}

impl RouteTelemetry {
    fn snapshot_row(&self, provider: &str) -> crate::route_snapshot::RouteStateRow {
        crate::route_snapshot::RouteStateRow {
            identity: self.identity.clone(),
            route_key: self.route_key.clone(),
            capacity_key: self.capacity_key.clone(),
            provider_id: provider.to_owned(),
            model_id: self.model_id.clone(),
            variant: self.variant.clone(),
            cooldown_until: None,
            quota_exhausted_until: None,
            quota_pressure: self.quota_pressure.map(SqlReal::as_f64),
            latency_ema_ms: self.latency_ema_ms.map(SqlReal::as_f64),
            success_ema: self.success_ema.map(SqlReal::as_f64),
            failure_backoff_until: None,
            failure_backoff_reason: None,
            last_error: self.last_error.clone(),
            wall_class: None,
            wall_unscoped: false,
        }
    }
}

fn overlay_route_blocks(
    row: &mut crate::route_snapshot::RouteStateRow,
    wall: Option<&StoredBlock>,
    failure: Option<&StoredBlock>,
) {
    if let Some(block) = wall {
        row.cooldown_until = block.cooldown_until.map(SqlReal::as_f64);
        row.quota_exhausted_until = block.quota_exhausted_until.map(SqlReal::as_f64);
    }
    if let Some(block) = wall.or(failure) {
        row.wall_class = block.wall_class.clone();
        row.wall_unscoped = block.wall_unscoped;
    }
    if let Some(block) = failure {
        row.failure_backoff_until = block.deadline.map(block_storage::Deadline::as_f64);
        row.failure_backoff_reason = block.reason.clone();
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Record {
    Block(StoredBlock),
    Authorization(ProbeAuthorization),
    Success(SuccessPool),
    Pool(PoolTelemetry),
    Provider(ProviderTelemetry),
    Route {
        provider: String,
        row: RouteTelemetry,
    },
    Eligibility(crate::AccountEligibilityFact),
    ModelRetired(ModelRetirement),
    ModelRetiredEvent(ModelRetirementReceipt),
}

#[derive(Clone, Default, PartialEq, Eq)]
struct Table {
    rows: Shards<i64, (String, Arc<Record>)>,
    keys: Shards<String, i64>,
    scopes: Shards<String, Shards<i64, ()>>,
}

impl Record {
    fn scopes(&self) -> Vec<String> {
        match self {
            // Pool checks inspect principal clocks under the empty provider;
            // admission checks inspect the same row by principal and admission.
            Self::Block(row) if row.block.kind == "principal" => vec![
                provider_scope(&row.block.scope.provider),
                exclusion_scope(
                    row.block.scope.principal.as_deref().unwrap_or(""),
                    row.block.scope.admission_id.as_deref().unwrap_or(""),
                ),
            ],
            // A quota hold is linked by its fence ID, not by its provider
            // column. Maintain that membership when a source is written or retired.
            Self::Block(row) if row.source_present && row.block.kind == "account" => {
                let mut scopes = vec![provider_scope(&row.block.scope.provider)];
                if let Some(id) = row.fence_id() {
                    if let Some(credential) = quota_hold_credential_key(&id) {
                        scopes.push(credential_quota_scope(credential));
                    }
                }
                scopes
            }
            Self::Block(row) => {
                let mut scopes = vec![provider_scope(&row.block.scope.provider)];
                if row.source_present
                    && row.cleared_at.is_none()
                    && matches!(row.block.kind.as_str(), "route" | "failure")
                    && matches!(
                        crate::route_identity::RouteIdentity::decode(&row.block.origin_key),
                        Ok(crate::route_identity::RouteIdentity::Spelling(_))
                    )
                {
                    scopes.push(SPELLING_ORIGINS_SCOPE.to_owned());
                }
                scopes
            }
            Self::Success(row) => vec![serde_json::json!(["fence", row.fence_id]).to_string()],
            Self::Pool(row) => vec![provider_scope(&row.provider)],
            Self::Provider(row) => vec![provider_scope(row.provider_key())],
            Self::Route { provider, .. } => vec![provider_scope(provider)],
            Self::Authorization(_)
            | Self::Eligibility(_)
            | Self::ModelRetired(_)
            | Self::ModelRetiredEvent(_) => Vec::new(),
        }
    }
}

const SPELLING_ORIGINS_SCOPE: &str = "spelling-origins";

fn provider_scope(provider: &str) -> String {
    serde_json::json!(["provider", provider]).to_string()
}

fn exclusion_scope(principal: &str, admission_id: &str) -> String {
    serde_json::json!(["exclusion", principal, admission_id]).to_string()
}

fn credential_quota_scope(origin_key: &str) -> String {
    format!("credential-quota:{origin_key}")
}

fn quota_hold_credential_key(id: &str) -> Option<&str> {
    let rest = id.strip_prefix("credential-quota:")?;
    // Credential IDs can contain colons. Read the JSON key to find the suffix
    // delimiter, then retain the original bytes used by the prefix comparison.
    let mut json = serde_json::Deserializer::from_str(rest).into_iter::<[String; 2]>();
    json.next()?.ok()?;
    let (key, suffix) = rest.split_at(json.byte_offset());
    suffix.starts_with(':').then_some(key)
}

impl Table {
    fn remove(&mut self, rowid: i64) {
        if let Some((key, record)) = self.rows.remove(&rowid) {
            if self.keys.get(&key) == Some(&rowid) {
                self.keys.remove(&key);
            }
            for scope in record.scopes() {
                if let Some(mut rowids) = self.scopes.get(&scope).cloned() {
                    rowids.remove(&rowid);
                    if rowids.len == 0 {
                        self.scopes.remove(&scope);
                    } else {
                        self.scopes.insert(scope, rowids);
                    }
                }
            }
        }
    }

    fn put(&mut self, rowid: i64, key: String, record: Option<Arc<Record>>) {
        // REPLACE deletes the previous primary key without reporting its
        // deletion to the update hook. Remove that row before installing it.
        if let Some(other) = self.keys.get(&key).copied().filter(|other| *other != rowid) {
            self.remove(other);
        }
        self.remove(rowid);
        if let Some(record) = record {
            for scope in record.scopes() {
                let mut rowids = self.scopes.get(&scope).cloned().unwrap_or_default();
                rowids.insert(rowid, ());
                self.scopes.insert(scope, rowids);
            }
            self.keys.insert(key.clone(), rowid);
            self.rows.insert(rowid, (key, record));
        }
    }

    fn scoped(&self, scope: &str) -> impl Iterator<Item = (i64, &Record)> {
        self.scopes
            .get(&scope.to_owned())
            .into_iter()
            .flat_map(|rows| rows.iter())
            .filter_map(|(rowid, ())| self.rows.get(rowid).map(|(_, row)| (*rowid, row.as_ref())))
    }
}

#[derive(Clone, Default, PartialEq, Eq)]
pub struct BlockState {
    enabled: bool,
    structured_routes: bool,
    tables: Vec<Table>,
    retained_billing: retained_billing::RetainedBilling,
}

impl std::fmt::Debug for BlockState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut tables = f.debug_map();
        for (name, table) in TABLES.iter().zip(&self.tables) {
            let rows: BTreeMap<_, _> = table.rows.iter().collect();
            tables.entry(name, &rows);
        }
        tables.finish()
    }
}

impl BlockState {
    pub fn load(conn: &Connection) -> rusqlite::Result<Self> {
        Self::load_with_marker(conn, super::MAINTENANCE_READ)
    }

    pub(crate) fn read(conn: &Connection) -> rusqlite::Result<Self> {
        Self::load_with_marker(conn, "")
    }

    fn load_with_marker(conn: &Connection, marker: &str) -> rusqlite::Result<Self> {
        if !conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='block')",
            [],
            |row| row.get::<_, bool>(0),
        )? {
            return Ok(Self::default());
        }
        let mut state = Self {
            enabled: true,
            structured_routes: true,
            tables: vec![Table::default(); TABLES.len()],
            // Only the writer's state load needs billing history. SQL readers
            // that build a view of standing blocks still load only held rows.
            retained_billing: if marker == super::MAINTENANCE_READ {
                retained_billing::RetainedBilling::load(conn)?
            } else {
                Default::default()
            },
        };
        for table in 0..TABLES.len() {
            if table == 3 {
                continue;
            }
            if matches!(table, MODEL_RETIRED_TABLE | MODEL_RETIRED_EVENT_TABLE)
                && !super::model_retirement::table_exists(conn, TABLES[table])?
            {
                continue;
            }
            let prepared = conn.prepare(&format!("{marker} {}", load_select(table)));
            #[cfg(any(test, feature = "test-support"))]
            let prepared = {
                if table == 6 && prepared.is_err() {
                    state.structured_routes = false;
                }
                legacy_route_select_on_missing_identity(conn, prepared, table, marker, "")
            };
            let mut statement = prepared?;
            let mut rows = statement.query([])?;
            while let Some(row) = rows.next()? {
                let (rowid, key, record) = decode(table, row)?;
                state.tables[table].put(rowid, key, record);
            }
        }
        Ok(state)
    }

    pub fn apply(&mut self, rows: &BlockRows) {
        if self.enabled {
            for change in &rows.0 {
                if change.table == 0 {
                    self.retained_billing.replace(
                        change.rowid,
                        &change.key,
                        change.retained_billing.clone(),
                    );
                }
                self.tables[change.table].put(
                    change.rowid,
                    change.key.clone(),
                    change.record.clone(),
                );
            }
        }
    }

    pub fn fingerprints(&self) -> Vec<(usize, Option<i64>)> {
        self.tables
            .iter()
            .map(|table| {
                (
                    table.rows.len,
                    table.rows.iter().map(|(rowid, _)| *rowid).max(),
                )
            })
            .collect()
    }

    pub fn shares_storage_with(&self, other: &Self) -> bool {
        self.tables.len() == other.tables.len()
            && self.tables.iter().zip(&other.tables).all(|(a, b)| {
                Arc::ptr_eq(&a.rows.shards, &b.rows.shards)
                    && Arc::ptr_eq(&a.keys.shards, &b.keys.shards)
                    && Arc::ptr_eq(&a.scopes.shards, &b.scopes.shards)
            })
    }

    pub fn table_sizes(&self) -> Vec<(&'static str, usize)> {
        TABLES
            .iter()
            .zip(&self.tables)
            .map(|(name, table)| (*name, table.rows.len))
            .collect()
    }

    #[cfg(test)]
    pub(super) fn source_count_for_test(&self, kind: &str) -> usize {
        self.block_rows()
            .filter(|row| row.block.kind == kind && row.source_present)
            .count()
    }

    fn rows(&self, table: usize) -> impl Iterator<Item = (i64, &Record)> {
        self.tables
            .get(table)
            .into_iter()
            .flat_map(|table| table.rows.iter())
            .map(|(rowid, (_, row))| (*rowid, row.as_ref()))
    }

    pub(crate) fn block_rows(&self) -> impl Iterator<Item = &StoredBlock> {
        self.rows(0).filter_map(|(_, record)| match record {
            Record::Block(row) => Some(row),
            _ => None,
        })
    }

    fn block_rows_for_admission(&self, provider: &str) -> impl Iterator<Item = &StoredBlock> {
        let table = &self.tables[0];
        table
            .scoped(&provider_scope(provider))
            .chain(
                (!provider.is_empty())
                    .then(|| table.scoped(&provider_scope("")))
                    .into_iter()
                    .flatten(),
            )
            .filter_map(|(_, record)| match record {
                Record::Block(row) => Some(row),
                _ => None,
            })
    }

    pub(crate) fn block(&self, kind: &str, origin_key: &str) -> Option<&StoredBlock> {
        let table = self.tables.first()?;
        let key = serde_json::json!([kind, origin_key]).to_string();
        let rowid = table.keys.get(&key)?;
        match &*table.rows.get(rowid)?.1 {
            Record::Block(row) => Some(row),
            _ => None,
        }
    }

    pub fn enabled(&self) -> bool {
        self.enabled
    }

    pub fn model_is_retired(&self, provider: &str, model: &str) -> bool {
        self.tables.get(MODEL_RETIRED_TABLE).is_some_and(|table| {
            table.rows.len != 0
                && table
                    .keys
                    .get(&serde_json::json!([provider, model]).to_string())
                    .is_some()
        })
    }

    pub fn model_retirements(&self) -> impl Iterator<Item = &ModelRetirement> {
        self.rows(MODEL_RETIRED_TABLE)
            .filter_map(|(_, record)| match record {
                Record::ModelRetired(report) => Some(report),
                _ => None,
            })
    }

    pub fn model_retirement_receipt(
        &self,
        principal: &str,
        event_id: &str,
    ) -> Option<&ModelRetirementReceipt> {
        let table = self.tables.get(MODEL_RETIRED_EVENT_TABLE)?;
        let rowid = table
            .keys
            .get(&serde_json::json!([principal, event_id]).to_string())?;
        match table.rows.get(rowid)?.1.as_ref() {
            Record::ModelRetiredEvent(receipt) => Some(receipt),
            _ => None,
        }
    }

    pub fn overlay_model_retirements(&self, facts: &mut [striatum_core::ModelFact]) {
        for fact in facts {
            if self.model_is_retired(&fact.provider_id, &fact.model_id) {
                fact.upstream_status =
                    Some(striatum_core::model_facts::UPSTREAM_STATUS_DEPRECATED.into());
            }
        }
    }

    pub fn stored_clocks(&self) -> impl Iterator<Item = (&Block, Option<i64>)> {
        self.block_rows()
            .filter(|row| row.managed && row.is_origin())
            .map(|row| (&row.block, row.cleared_at))
    }

    pub(crate) fn pending_clock(&self, kind: &str, key: &str) -> Option<&Block> {
        self.block(kind, key).map(|row| &row.block)
    }

    pub(crate) fn source_record(&self, kind: &str, key: &str) -> Option<&StoredBlock> {
        self.block(kind, key).filter(|row| row.source_present)
    }

    pub fn clock(&self, kind: &str, origin_key: &str) -> Option<(&Block, Option<i64>)> {
        self.block(kind, origin_key)
            .filter(|row| row.managed && row.is_origin())
            .map(|row| (&row.block, row.cleared_at))
    }

    /// Billing evidence remains useful after a source stops carrying a live
    /// recheck clock. A continuation must not recreate a more recent clearance.
    pub fn billing_refusal_evidence(
        &self,
        kind: &str,
        provider: &str,
        credential: &str,
    ) -> Option<(i64, Option<i64>, Option<&str>)> {
        if !retained_billing::is_billing_origin(kind) {
            return None;
        }
        let origin = serde_json::json!([provider, credential]).to_string();
        if let Some(row) = self.block(kind, &origin).filter(|row| row.is_origin()) {
            return Some((
                row.block.evidence_at,
                row.cleared_at,
                row.listing_fingerprint.as_deref(),
            ));
        }
        let key = serde_json::json!([kind, origin]).to_string();
        self.retained_billing.get(&key).map(|row| {
            (
                row.evidence_at,
                Some(row.cleared_at),
                row.fingerprint.as_deref(),
            )
        })
    }

    pub fn live_clocks(&self) -> HashMap<(&str, &str), &Block> {
        self.stored_clocks()
            .filter(|(_, cleared_at)| cleared_at.is_none())
            .map(|(block, _)| ((block.kind.as_str(), block.origin_key.as_str()), block))
            .collect()
    }

    pub fn clocks_claimed_by(&self, owner: &str) -> Vec<(&Block, Option<i64>)> {
        self.stored_clocks()
            .filter(|(block, _)| block.claim_owner.as_deref() == Some(owner))
            .collect()
    }

    fn view_origin(&self, row: &StoredBlock) -> Option<ViewOrigin> {
        if !row.source_present || !row.is_origin() {
            return None;
        }
        let mut origin = row.origin();
        if origin.kind == "credential" {
            origin.quota = Some(
                self.tables[0]
                    .scopes
                    .get(&credential_quota_scope(&origin.origin_key))
                    .is_some(),
            );
        }
        Some(origin)
    }

    fn view_rows<'a>(
        &'a self,
        rows: impl Iterator<Item = &'a StoredBlock>,
    ) -> Vec<((u8, i64), ViewOrigin)> {
        rows.filter_map(|row| {
            count_recheck_row_visit();
            let origin = self.view_origin(row)?;
            if row.block.kind == "route"
                && (!self.structured_routes
                    || crate::route_identity::RouteIdentity::decode(&row.block.origin_key)
                        .is_ok_and(|id| id.typed().is_some()))
                && self
                    .block(
                        "provider",
                        &serde_json::json!([row.block.scope.provider]).to_string(),
                    )
                    .is_some_and(|provider| {
                        provider.source_present
                            && provider.cleared_at.is_none()
                            && provider.scope_error == row.scope_error
                            && provider.observed_at == row.observed_at
                            && provider.cooldown_until.map(SqlReal::as_f64).unwrap_or(0.0)
                                >= row.cooldown_until.map(SqlReal::as_f64).unwrap_or(0.0)
                            && provider
                                .quota_exhausted_until
                                .map(SqlReal::as_f64)
                                .unwrap_or(0.0)
                                >= row
                                    .quota_exhausted_until
                                    .map(SqlReal::as_f64)
                                    .unwrap_or(0.0)
                    })
            {
                return None;
            }
            Some((
                (super::view_branch(&row.block.kind), row.source_order),
                origin,
            ))
        })
        .collect()
    }

    pub fn view_origins(&self) -> Vec<ViewOrigin> {
        let mut rows: Vec<_> = self
            .view_rows(self.block_rows())
            .into_iter()
            .map(|(_, row)| row)
            .collect();
        rows.sort_by(|a, b| (&a.kind, &a.origin_key).cmp(&(&b.kind, &b.origin_key)));
        rows
    }

    pub fn view_origins_in_scan_order(&self) -> Vec<ViewOrigin> {
        self.scan_order(self.block_rows())
    }

    /// Every current source, including a route hidden by its provider's
    /// covering wall. Expiry retires the provider's source and the hidden
    /// route's source together, so the route cannot reappear once its provider
    /// is retired.
    pub(crate) fn source_origins(&self) -> Vec<ViewOrigin> {
        self.block_rows()
            .filter_map(|row| self.view_origin(row))
            .collect()
    }

    /// Whether a provider-supplied pause has passed its retry time, so the
    /// writer must retire its block rows before admitting. Admissions with no
    /// such pause skip that write entirely.
    pub fn has_expired_rate_limit(&self, now: i64) -> bool {
        self.block_rows().any(|row| {
            row.source_present
                && row.is_origin()
                && row.block.lifetime == striatum_core::blocks::LifetimeClass::NonQuota
                && (matches!(row.block.kind.as_str(), "observation" | "pool_rate")
                    || (matches!(
                        row.block.kind.as_str(),
                        "route" | "provider" | "transient_route"
                    ) && row.reason.as_deref()
                        == Some(crate::block_storage::PROVIDER_RETRY_REASON)))
                && row
                    .deadline
                    .is_some_and(|deadline| deadline.as_f64() <= now as f64)
        })
    }

    fn scan_order<'a>(&'a self, rows: impl Iterator<Item = &'a StoredBlock>) -> Vec<ViewOrigin> {
        let mut rows = self.view_rows(rows);
        rows.sort_by_key(|(position, _)| *position);
        rows.into_iter().map(|(_, row)| row).collect()
    }

    fn clocks(&self, rowid_order: bool) -> fence_rechecks::Clocks {
        self.block_rows()
            .inspect(|_| count_recheck_row_visit())
            .filter(|row| row.managed && row.is_origin())
            .map(|row| {
                let mut block = row.block.clone();
                block.cleared_models = row.cleared_models.clone();
                if !rowid_order {
                    block.cleared_models.sort();
                }
                (
                    (block.kind.clone(), block.origin_key.clone()),
                    (block, row.cleared_at),
                )
            })
            .collect()
    }

    pub fn blocks(&self, now: i64) -> striatum_core::RouteStateResult<LoadedBlocks> {
        let mut loaded =
            fence_rechecks::derive_blocks(self.clocks(false), &[], self.view_origins(), now)
                .map_err(crate::err)?;
        for block in &mut loaded.blocks {
            self.pending_claim_history(block);
            block.cleared_models.sort();
        }
        loaded
            .blocks
            .sort_by(|a, b| (&a.kind, &a.origin_key).cmp(&(&b.kind, &b.origin_key)));
        loaded
            .cleared_evidence
            .sort_by(|a, b| (&a.kind, &a.origin_key).cmp(&(&b.kind, &b.origin_key)));
        Ok(loaded)
    }

    pub fn fence_rechecks(&self, now: i64) -> striatum_core::RouteStateResult<Vec<FenceRecheck>> {
        let mut loaded = fence_rechecks::derive_blocks(
            self.clocks(true),
            &[],
            self.view_origins_in_scan_order(),
            now,
        )
        .map_err(crate::err)?;
        for block in &mut loaded.blocks {
            self.pending_claim_history(block);
        }
        Ok(loaded
            .blocks
            .iter()
            .map(|block| self.fence_recheck(block))
            .collect())
    }

    fn fence_recheck(&self, block: &Block) -> FenceRecheck {
        let mut recheck = FenceRecheck::from(block);
        if block.kind == "credential" {
            if let Some(StoredBlock {
                meta: Meta::Credential(meta),
                ..
            }) = self.block(&block.kind, &block.origin_key)
            {
                recheck.console_credit_micros_at_refusal = meta.console_credit_micros_at_refusal;
            }
        }
        recheck
    }

    /// Only the requested provider and provider-less origins can apply during admission.
    pub fn admission_fence_rechecks(
        &self,
        provider: &str,
        now: i64,
    ) -> striatum_core::RouteStateResult<Vec<FenceRecheck>> {
        if !self.enabled() {
            return Ok(Vec::new());
        }
        let mut observations = Vec::new();
        let rows = self.block_rows_for_admission(provider).inspect(|row| {
            if row.managed
                && row.is_origin()
                && !row.source_present
                && row.block.kind == "observation"
                && row.cleared_at.is_none()
            {
                let mut recheck = FenceRecheck::from(&row.block);
                recheck.cleared_models.clone_from(&row.cleared_models);
                observations.push(recheck);
            }
        });
        let mut rechecks = Vec::new();
        for origin in self.scan_order(rows) {
            let prior = self
                .block(&origin.kind, &origin.origin_key)
                .filter(|row| row.managed && row.is_origin());
            if let Some(mut block) = fence_rechecks::derive_block(
                origin,
                prior.map(|row| (&row.block, row.cleared_at)),
                now,
            )
            .map_err(crate::err)?
            {
                if let Some(row) = prior.filter(|row| row.block.evidence == block.evidence) {
                    block.cleared_models.clone_from(&row.cleared_models);
                }
                self.pending_claim_history(&mut block);
                rechecks.push(self.fence_recheck(&block));
            }
        }
        rechecks.extend(observations);
        Ok(rechecks)
    }

    // A replacement source can be read before its keyed registration. Its
    // prior claim still bounds the effective schedule during that interval.
    fn pending_claim_history(&self, block: &mut Block) {
        let Some(row) = self
            .block(&block.kind, &block.origin_key)
            .filter(|row| !row.managed)
        else {
            return;
        };
        // Model clears belong to this source evidence even before its first
        // clock registration; operators see them before periodic synchronization.
        block.cleared_models = row.cleared_models.clone();
        let Some(claimed) = row.block.last_claimed_at else {
            return;
        };
        block.last_claimed_at = Some(claimed);
        if block.evidence_at < claimed {
            block.next_recheck_at = block.next_recheck_at.max(row.block.next_recheck_at);
        }
        block.reset_check_at = block.reset_check_at.filter(|reset| *reset > claimed);
    }

    pub fn source_origin(&self, kind: &str, origin_key: &str) -> Option<ViewOrigin> {
        let mut origin = self
            .block(kind, origin_key)
            .and_then(|row| self.view_origin(row))?;
        if kind == "credential" {
            origin.quota = None;
        }
        Some(origin)
    }

    pub fn eligibility(&self) -> Vec<crate::AccountEligibilityFact> {
        let mut rows: Vec<_> = self
            .rows(7)
            .filter_map(|(_, record)| match record {
                Record::Eligibility(row) => Some(row.clone()),
                _ => None,
            })
            .collect();
        rows.sort_by(|a, b| {
            (&a.provider, &a.credential_id, &a.model).cmp(&(
                &b.provider,
                &b.credential_id,
                &b.model,
            ))
        });
        rows
    }

    pub fn size_refusals(&self) -> Vec<crate::AccountSizeRefusal> {
        let mut rows: Vec<_> = self
            .block_rows()
            .filter(|row| {
                row.source_present && matches!(row.block.kind.as_str(), "size" | "non_quota_size")
            })
            .collect();
        rows.sort_by_key(|row| {
            (
                u8::from(row.block.kind == "non_quota_size"),
                row.source_order,
            )
        });
        rows.into_iter().filter_map(StoredBlock::size).collect()
    }

    pub fn size_refusal(
        &self,
        quota: bool,
        provider: &str,
        credential: &str,
        model: &str,
        size_class: i64,
    ) -> Option<crate::AccountSizeRefusal> {
        self.block(
            if quota { "size" } else { "non_quota_size" },
            &serde_json::json!([provider, credential, model, size_class]).to_string(),
        )
        .filter(|row| row.source_present)
        .and_then(StoredBlock::size)
    }

    pub fn route_fences(&self, class: &str) -> Vec<crate::AccountRouteFence> {
        let mut rows: Vec<_> = self
            .block_rows()
            .filter(|row| {
                row.source_present
                    && row.wall_class.as_deref() == Some(class)
                    && if class == "quota" {
                        row.block.kind == "account_route"
                    } else {
                        matches!(
                            row.block.kind.as_str(),
                            "non_quota_route" | "transient_route"
                        )
                    }
            })
            .filter_map(StoredBlock::route_fence)
            .collect();
        rows.sort_by(|a, b| {
            (&a.provider, &a.credential_id, &a.model).cmp(&(
                &b.provider,
                &b.credential_id,
                &b.model,
            ))
        });
        rows
    }

    pub(crate) fn route_cooldowns_for_clear(
        &self,
        target: Option<striatum_core::RouteId<&str>>,
        base: bool,
        spelling: Option<&str>,
    ) -> Vec<(crate::route_identity::RouteIdentity, crate::CooldownState)> {
        use crate::route_identity::RouteIdentity;
        let cooldown = |block: Option<&StoredBlock>| crate::CooldownState {
            cooldown_until: block
                .and_then(|row| row.cooldown_until)
                .map(SqlReal::as_f64),
            quota_exhausted_until: block
                .and_then(|row| row.quota_exhausted_until)
                .map(SqlReal::as_f64),
        };
        let mut rows = self
            .rows(6)
            .filter_map(|(_, record)| {
                let Record::Route { row, .. } = record else {
                    return None;
                };
                let identity = row.identity.as_ref()?;
                let route = identity.typed()?;
                let target = target?;
                if route != target && !(base && route.capacity() == target.capacity()) {
                    return None;
                }
                let block = self
                    .block("route", &identity.key())
                    .filter(|row| row.source_present)
                    .or_else(|| {
                        let provider = route.capacity().provider();
                        let inherited = self
                            .block("provider", &serde_json::json!([provider]).to_string())
                            .filter(|source| source.source_present)?;
                        let model = route.capacity().model();
                        (!inherited
                            .cleared_models
                            .iter()
                            .any(|cleared| cleared == model))
                        .then_some(inherited)
                    });
                Some((identity.clone(), cooldown(block)))
            })
            .collect::<Vec<_>>();
        if let Some(spelling) = spelling {
            let identity = RouteIdentity::Spelling(spelling.to_owned());
            let key = identity.key();
            rows.push((
                identity,
                cooldown(self.block("route", &key).filter(|row| row.source_present)),
            ));
        }
        rows.sort_by_cached_key(|(id, _)| id.route_key());
        rows
    }

    pub(crate) fn has_spelling_route(&self, spelling: &str) -> bool {
        let key = crate::route_identity::RouteIdentity::Spelling(spelling).key();
        self.tables[6].keys.get(&key).is_some()
            || ["route", "failure"]
                .into_iter()
                .any(|kind| self.block(kind, &key).is_some_and(|row| row.source_present))
    }

    pub(crate) fn route_fences_for_clear(
        &self,
        provider: &str,
        model: &str,
    ) -> Vec<crate::AccountRouteFence> {
        let mut rows = self
            .block_rows()
            .filter(|row| {
                row.source_present
                    && row.block.scope.provider == provider
                    && row.block.scope.model.as_deref() == Some(model)
                    && ((row.block.kind == "account_route" && row.is_origin())
                        || matches!(
                            row.block.kind.as_str(),
                            "non_quota_route" | "transient_route"
                        ))
            })
            .filter_map(|row| {
                row.route_fence().map(|fence| {
                    (
                        fence,
                        if row.block.kind == "account_route" {
                            0
                        } else {
                            1
                        },
                        row.source_order,
                    )
                })
            })
            .collect::<Vec<_>>();
        rows.sort_by(|a, b| (&a.0.credential_id, a.1, a.2).cmp(&(&b.0.credential_id, b.1, b.2)));
        rows.into_iter().map(|(fence, _, _)| fence).collect()
    }

    pub fn account_route_fence(
        &self,
        provider: &str,
        credential: &str,
        model: &str,
    ) -> Option<(crate::AccountRouteFence, Option<&str>, Option<i64>)> {
        let row = self
            .block(
                "account_route",
                &serde_json::json!([provider, credential, model]).to_string(),
            )
            .filter(|row| row.source_present)?;
        Some((
            row.route_fence()?,
            row.wall_class.as_deref(),
            row.last_reported_at,
        ))
    }

    pub fn non_quota_route_fence(
        &self,
        provider: &str,
        credential: &str,
        model: &str,
        wall_kind: &str,
    ) -> Option<(crate::AccountRouteFence, i64)> {
        let row = self
            .block(
                if wall_kind == "transient" {
                    "transient_route"
                } else {
                    "non_quota_route"
                },
                &serde_json::json!([provider, credential, model]).to_string(),
            )
            .filter(|row| row.source_present && row.wall_class.as_deref() == Some(wall_kind))?;
        Some((row.route_fence()?, row.block.evidence_at))
    }

    pub fn route_fence_latest_reports(&self) -> BTreeMap<String, i64> {
        let mut reports = BTreeMap::new();
        for row in self
            .block_rows()
            .filter(|row| row.source_present && row.block.kind == "account_route")
        {
            if let Some(credential) = &row.block.scope.credential_id {
                let at = row
                    .last_reported_at
                    .or(row.recorded_at)
                    .unwrap_or(row.block.evidence_at);
                reports
                    .entry(credential.clone())
                    .and_modify(|latest: &mut i64| *latest = (*latest).max(at))
                    .or_insert(at);
            }
        }
        reports
    }

    pub fn entitlement_fences(
        &self,
    ) -> Vec<striatum_core::route_state_store::CredentialEntitlementFence> {
        let mut rows: Vec<_> = self
            .block_rows()
            .filter_map(StoredBlock::entitlement)
            .collect();
        rows.sort_by(|a, b| {
            (&a.provider_id, &a.credential_id).cmp(&(&b.provider_id, &b.credential_id))
        });
        rows
    }

    pub fn pool_billing_walls(&self) -> Vec<crate::PoolBillingWall> {
        self.block_rows()
            .filter_map(crate::PoolBillingWall::from_block)
            .collect()
    }

    pub fn entitlement_fence(
        &self,
        provider: &str,
        credential: &str,
    ) -> Option<striatum_core::route_state_store::CredentialEntitlementFence> {
        self.block(
            "credential",
            &serde_json::json!([provider, credential]).to_string(),
        )
        .and_then(StoredBlock::entitlement)
    }

    pub fn account_fence(
        &self,
        fence_id: &str,
    ) -> Option<(crate::AccountFenceRow, Option<&str>, &str)> {
        let row = self
            .block("account", &serde_json::json!([fence_id]).to_string())
            .filter(|row| row.source_present)?;
        Some((
            row.account_fence()?,
            row.pool_key_json.as_deref(),
            row.recovery_set_json.as_deref()?,
        ))
    }

    pub fn active_fences(&self, provider: &str) -> Vec<crate::AccountFenceRow> {
        let mut rows: Vec<_> = self
            .block_rows()
            .filter(|row| row.block.scope.provider == provider)
            .filter_map(StoredBlock::account_fence)
            .collect();
        rows.sort_by(|a, b| (a.created_at, &a.fence_id).cmp(&(b.created_at, &b.fence_id)));
        rows
    }

    pub fn active_fence_providers(&self) -> Vec<String> {
        self.block_rows()
            .filter(|row| row.source_present && row.block.kind == "account")
            .map(|row| row.block.scope.provider.clone())
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .collect()
    }

    pub fn active_pool_fences(
        &self,
        provider: &str,
    ) -> striatum_core::RouteStateResult<Vec<crate::AccountPoolFenceRow>> {
        use striatum_core::accounts::PoolKey;
        self.active_fences(provider)
            .into_iter()
            .map(|evidence| {
                let row = self
                    .block(
                        "account",
                        &serde_json::json!([evidence.fence_id]).to_string(),
                    )
                    .expect("active fence has its block");
                let mut recovery_set: Vec<PoolKey> = serde_json::from_str(
                    row.recovery_set_json
                        .as_deref()
                        .expect("account recovery set was decoded by kind"),
                )
                .map_err(crate::err)?;
                let healed = self
                    .success_pools()
                    .filter(|pool| {
                        pool.fence_id == evidence.fence_id
                            && pool.evidence_at == evidence.observed_at.min(evidence.created_at)
                    })
                    .map(|pool| serde_json::from_str::<PoolKey>(&pool.pool_key_json))
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(crate::err)?;
                recovery_set.retain(|pool| !healed.contains(pool));
                Ok(crate::AccountPoolFenceRow {
                    evidence,
                    pool_key: row
                        .pool_key_json
                        .as_deref()
                        .map(serde_json::from_str)
                        .transpose()
                        .map_err(crate::err)?,
                    recovery_set,
                })
            })
            .collect()
    }

    pub fn credential_quota_classification(
        &self,
        provider: &str,
        credential: &str,
        proposed: bool,
    ) -> (bool, bool) {
        if !self.enabled {
            return (proposed, false);
        }
        let classified = self
            .block(
                "credential",
                &serde_json::json!([provider, credential]).to_string(),
            )
            .filter(|row| row.source_present && row.managed && row.block.classified);
        (
            classified.map_or(proposed, |row| {
                row.block.lifetime == striatum_core::blocks::LifetimeClass::Quota
            }),
            classified.is_none(),
        )
    }

    pub fn admission_exclusions(
        &self,
        principal: &str,
        admission_id: &str,
    ) -> Vec<crate::AccountExclusionRow> {
        let Some(table) = self.tables.first() else {
            return Vec::new();
        };
        let mut rows: Vec<_> = table
            .scoped(&exclusion_scope(principal, admission_id))
            .filter_map(|(_, record)| match record {
                Record::Block(row) => row.exclusion(),
                _ => None,
            })
            .collect();
        rows.sort_by(|a, b| a.credential_id.cmp(&b.credential_id));
        rows
    }

    pub fn exclusion_count(&self, principal: &str, credential_id: &str) -> i64 {
        self.block_rows()
            .filter(|row| {
                row.source_present
                    && row.block.kind == "principal"
                    && row.block.scope.principal.as_deref() == Some(principal)
                    && row.block.scope.credential_id.as_deref() == Some(credential_id)
            })
            .count() as i64
    }

    pub fn authorizations(&self) -> impl Iterator<Item = &ProbeAuthorization> {
        self.rows(1).filter_map(|(_, record)| match record {
            Record::Authorization(row) => Some(row),
            _ => None,
        })
    }

    pub fn authorization_owners(&self) -> Vec<String> {
        self.authorizations()
            .map(|row| row.owner.clone())
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .collect()
    }

    /// Current test authorizations for these exact origins, ordered by owner and
    /// origin. Old evidence, superseded generations and cleared clocks do not
    /// describe an in-flight test.
    pub fn probe_authorizations_for_origins(
        &self,
        origins: &[crate::FenceRecheck],
    ) -> Vec<ProbeAuthorization> {
        let mut rows: Vec<_> = self
            .authorizations()
            .filter(|row| {
                origins.iter().any(|origin| {
                    origin.kind == row.kind
                        && origin.origin_key == row.origin_key
                        && origin.evidence == row.evidence
                        && origin.evidence_at == row.evidence_at
                }) && self
                    .clock(&row.kind, &row.origin_key)
                    .is_some_and(|(clock, cleared)| {
                        cleared.is_none()
                            && clock.evidence == row.evidence
                            && clock.evidence_at == row.evidence_at
                            && clock.claim_generation == row.claim_generation
                            && clock
                                .claim_owner
                                .as_ref()
                                .is_none_or(|owner| owner == &row.owner)
                    })
            })
            .cloned()
            .collect();
        rows.sort_by(|a, b| {
            (&a.owner, &a.kind, &a.origin_key).cmp(&(&b.owner, &b.kind, &b.origin_key))
        });
        rows
    }

    pub fn authorizations_of(&self, owner: &str) -> Vec<ProbeAuthorization> {
        let mut rows: Vec<_> = self
            .authorizations()
            .filter(|row| row.owner == owner)
            .cloned()
            .collect();
        rows.sort_by(|a, b| (&a.kind, &a.origin_key).cmp(&(&b.kind, &b.origin_key)));
        rows
    }

    pub fn success_pools(&self) -> impl Iterator<Item = &SuccessPool> {
        self.rows(2).filter_map(|(_, record)| match record {
            Record::Success(row) => Some(row),
            _ => None,
        })
    }

    pub fn probe_release(&self, owner: &str) -> Vec<(ProbeAuthorization, bool)> {
        self.authorizations_of(owner)
            .into_iter()
            .map(|row| {
                let current =
                    self.clock(&row.kind, &row.origin_key)
                        .is_some_and(|(clock, cleared)| {
                            cleared.is_none()
                                && clock.evidence == row.evidence
                                && clock.evidence_at == row.evidence_at
                                && clock.claim_generation == row.claim_generation
                        });
                (row, current)
            })
            .collect()
    }

    pub fn apply_probe_release(&mut self, owner: &str, now: i64) {
        for (authorization, current) in self.probe_release(owner) {
            if !current {
                continue;
            }
            let mut row = self
                .block(&authorization.kind, &authorization.origin_key)
                .expect("current authorization has a block")
                .clone();
            row.block.next_recheck_at = now;
            if !FenceRecheck::from(&row.block).keeps_billing_claim_time() {
                row.block.last_claimed_at = None;
            }
            row.block.claim_owner = None;
            row.block.claim_generation += 1;
            let key = serde_json::json!([row.block.kind, row.block.origin_key]).to_string();
            self.tables[0].put(row.rowid, key, Some(Arc::new(Record::Block(row))));
        }
        let rowids: Vec<_> = self
            .rows(1)
            .filter_map(|(rowid, record)| match record {
                Record::Authorization(row) if row.owner == owner => Some(rowid),
                _ => None,
            })
            .collect();
        for rowid in rowids {
            self.tables[1].remove(rowid);
        }
    }

    pub fn clock_rechecks(&self) -> Vec<FenceRecheck> {
        let mut rows: Vec<_> = self
            .clocks(true)
            .into_values()
            .filter(|(_, cleared)| cleared.is_none())
            .map(|(block, _)| self.fence_recheck(&block))
            .collect();
        rows.sort_by(|a, b| (&a.kind, &a.origin_key).cmp(&(&b.kind, &b.origin_key)));
        rows
    }

    pub fn needs_sync(&self) -> bool {
        let mut clocks: HashMap<_, _> = self
            .stored_clocks()
            .map(|(block, _)| {
                (
                    (block.kind.clone(), block.origin_key.clone()),
                    block.evidence.clone(),
                )
            })
            .collect();
        for origin in self.view_origins_in_scan_order() {
            if clocks.remove(&(origin.kind, origin.origin_key)).as_deref()
                != Some(origin.evidence.as_str())
            {
                return true;
            }
        }
        clocks.keys().any(|(kind, _)| kind != "observation")
    }

    pub fn pool_key_rows(
        &self,
        provider: &str,
    ) -> rusqlite::Result<Vec<(String, Option<i64>, Option<i64>, Option<i64>)>> {
        let mut rows = Vec::new();
        for (_, record) in self.rows(4) {
            let Record::Pool(row) = record else {
                continue;
            };
            if row.provider != provider {
                continue;
            }
            let last = match &row.last_used_at {
                SqlValue::Null => None,
                SqlValue::Integer(at) => Some(*at),
                other => {
                    return Err(rusqlite::Error::InvalidColumnType(
                        1,
                        "pool_key_state time".into(),
                        other.data_type(),
                    ))
                }
            };
            let key = serde_json::json!([provider, row.credential_id]).to_string();
            let deadline = |kind| {
                self.block(kind, &key)
                    .filter(|row| row.source_present)
                    .and_then(|row| row.deadline)
                    .and_then(block_storage::Deadline::integer)
            };
            rows.push((
                row.credential_id.clone(),
                last,
                deadline("pool_billing"),
                deadline("pool_rate"),
            ));
        }
        Ok(rows)
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn provider_cooldown(
        &self,
        provider: &str,
    ) -> striatum_core::RouteStateResult<Option<striatum_core::ProviderCooldownState>> {
        let key = crate::route_snapshot::provider_lookup_key(provider)?;
        let telemetry = self.rows(5).find_map(|(_, record)| match record {
            Record::Provider(row) if row.provider_key() == key => Some(row),
            _ => None,
        });
        let Some(telemetry) = telemetry else {
            return Ok(None);
        };
        let mut row = telemetry.snapshot_row();
        if let Some(block) = self
            .block("provider", &serde_json::json!([key]).to_string())
            .filter(|row| row.source_present)
        {
            row.cooldown_until = block.cooldown_until.map(SqlReal::as_f64);
            row.quota_exhausted_until = block.quota_exhausted_until.map(SqlReal::as_f64);
            row.wall_class = block.wall_class.clone();
        }
        crate::route_snapshot::provider_cooldown(Some(&row))
    }

    pub fn route_state_snapshot(
        &self,
        now: f64,
        recheck_now: i64,
    ) -> striatum_core::RouteStateResult<striatum_core::model_router::ModelRouteStateSnapshot> {
        use crate::route_identity::RouteIdentity;
        let mut rows = Vec::new();
        for (rowid, record) in self.rows(6) {
            let Record::Route {
                provider,
                row: telemetry,
            } = record
            else {
                continue;
            };
            let key = telemetry.identity.as_ref().map_or_else(
                || RouteIdentity::Spelling(&telemetry.route_key).key(),
                RouteIdentity::key,
            );
            let spelling_only = matches!(telemetry.identity, Some(RouteIdentity::Spelling(_)));
            let source = |kind| {
                self.block(kind, &key).filter(|row| {
                    row.source_present && (!spelling_only || row.cleared_at.is_none())
                })
            };
            let wall = source("route");
            // Provider pressure still applies when this route predates it or
            // an older model refusal has healed. Keep independent route
            // evidence when present; an explicit provider-model clear prevents
            // inheritance from the provider block.
            let wall = wall.or_else(|| {
                let typed = telemetry.identity.as_ref().and_then(RouteIdentity::typed);
                let (provider, model) = if let Some(route) = &typed {
                    (route.capacity().provider(), route.capacity().model())
                } else if spelling_only {
                    return None;
                } else {
                    let provider =
                        striatum_core::model_facts::derive_provider_key(&telemetry.route_key)?;
                    let model = telemetry
                        .capacity_key
                        .strip_prefix(provider)
                        .and_then(|key| key.strip_prefix('/'))
                        .unwrap_or("");
                    (provider, model)
                };
                self.block("provider", &serde_json::json!([provider]).to_string())
                    .filter(|row| {
                        row.source_present
                            && !row
                                .cleared_models
                                .iter()
                                .any(|cleared| cleared.as_str() == model)
                    })
            });
            let failure = source("failure");
            let mut row = telemetry.snapshot_row(provider);
            overlay_route_blocks(&mut row, wall, failure);
            rows.push((rowid, row));
        }
        rows.sort_by_key(|(rowid, _)| *rowid);
        let mut rows: Vec<_> = rows.into_iter().map(|(_, row)| row).collect();
        // A quarantined legacy block can own its spelling without owning the
        // telemetry row with that name. Do not copy that row's counters.
        let mut orphan_keys = std::collections::BTreeSet::new();
        if self.structured_routes {
            for (_, record) in self.tables[0].scoped(SPELLING_ORIGINS_SCOPE) {
                if let Record::Block(block) = record {
                    if self.tables[6].keys.get(&block.block.origin_key).is_none() {
                        orphan_keys.insert(&block.block.origin_key);
                    }
                }
            }
        }
        for key in orphan_keys {
            let identity = RouteIdentity::decode(key).map_err(crate::err)?;
            let RouteIdentity::Spelling(spelling) = &identity else {
                continue;
            };
            let source = |kind| {
                self.block(kind, key)
                    .filter(|row| row.source_present && row.cleared_at.is_none())
            };
            let wall = source("route");
            let failure = source("failure");
            let Some(scope) = wall.or(failure) else {
                continue;
            };
            let telemetry = RouteTelemetry {
                route_key: spelling.clone(),
                capacity_key: String::new(),
                model_id: wall
                    .and_then(|row| row.block.scope.model.clone())
                    .or_else(|| failure.and_then(|row| row.block.scope.model.clone()))
                    .unwrap_or_default(),
                identity: Some(identity),
                variant: None,
                quota_pressure: None,
                latency_ema_ms: None,
                success_ema: None,
                last_error: wall
                    .and_then(|row| row.scope_error.clone())
                    .or_else(|| failure.and_then(|row| row.scope_error.clone())),
            };
            let mut row = telemetry.snapshot_row(&scope.block.scope.provider);
            overlay_route_blocks(&mut row, wall, failure);
            rows.push(row);
        }
        crate::route_snapshot::overlay(&rows, &self.fence_rechecks(recheck_now)?, self.enabled, now)
    }

    pub fn routes_stamped_by_provider(
        &self,
        provider: &str,
        observed_at: i64,
        admitted_at: i64,
    ) -> Vec<(
        String,
        String,
        rusqlite::types::Value,
        rusqlite::types::Value,
    )> {
        let Some(covering) = self.block("provider", &serde_json::json!([provider]).to_string())
        else {
            return Vec::new();
        };
        self.block_rows()
            .filter(|row| {
                row.source_present
                    && row.block.kind == "route"
                    && crate::route_identity::RouteIdentity::decode(&row.block.origin_key)
                        .is_ok_and(|id| id.provider() == Some(provider))
                    && row.scope_error == covering.scope_error
                    && row.observed_at == Some(observed_at)
                    && observed_at < admitted_at
                    && row.cooldown_until.map(SqlReal::as_f64).unwrap_or(0.0)
                        <= covering.cooldown_until.map(SqlReal::as_f64).unwrap_or(0.0)
                    && row
                        .quota_exhausted_until
                        .map(SqlReal::as_f64)
                        .unwrap_or(0.0)
                        <= covering
                            .quota_exhausted_until
                            .map(SqlReal::as_f64)
                            .unwrap_or(0.0)
            })
            .map(|row| {
                (
                    if self.structured_routes {
                        row.block.origin_key.clone()
                    } else {
                        crate::route_identity::RouteIdentity::decode(&row.block.origin_key)
                            .expect("source key validated")
                            .route_key()
                    },
                    row.block.evidence.clone(),
                    row.scope_error
                        .clone()
                        .map_or(rusqlite::types::Value::Null, rusqlite::types::Value::Text),
                    rusqlite::types::Value::Integer(observed_at),
                )
            })
            .collect()
    }

    fn compare_rows<'a>(
        &self,
        conn: &Connection,
        table: usize,
        statement: &str,
        params: impl rusqlite::Params,
        held: impl Iterator<Item = (i64, &'a Record)>,
    ) -> rusqlite::Result<()> {
        let sql = conn
            .prepare_cached(statement)?
            .query_map(params, |row| decode(table, row))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let mut sql: Vec<_> = sql
            .into_iter()
            .filter_map(|(rowid, _, record)| record.map(|record| (rowid, record)))
            .collect();
        let mut state: Vec<_> = held.collect();
        sql.sort_by_key(|(rowid, _)| *rowid);
        state.sort_by_key(|(rowid, _)| *rowid);
        if sql.len() != state.len()
            || !sql
                .iter()
                .zip(state)
                .all(|((sql_rowid, sql), (rowid, state))| {
                    *sql_rowid == rowid && sql.as_ref() == state
                })
        {
            return Err(super::diverged(format_args!(
                "the {} rows differ from the state's",
                TABLES[table]
            )));
        }
        Ok(())
    }
    #[cfg(test)]
    fn check_block(&self, conn: &Connection, kind: &str, origin_key: &str) -> rusqlite::Result<()> {
        let statement = format!(
            "{} {} WHERE kind=?1 AND origin_key=?2",
            super::STATE_CHECK,
            select(0)
        );
        let key = serde_json::json!([kind, origin_key]).to_string();
        let table = &self.tables[0];
        let held = table
            .keys
            .get(&key)
            .and_then(|rowid| table.rows.get(rowid).map(|(_, row)| (*rowid, row.as_ref())));
        self.compare_rows(conn, 0, &statement, [kind, origin_key], held.into_iter())
    }
    pub fn check_clock(
        &self,
        conn: &Connection,
        kind: &str,
        origin_key: &str,
    ) -> rusqlite::Result<()> {
        let sql = conn.query_row(&format!("{} SELECT {} FROM block WHERE kind=?1 AND origin_key=?2 AND is_origin=1 AND managed=1 AND (cleared_by IS NULL OR cleared_by='kept') AND (source_present=1 OR kind='observation')",super::STATE_CHECK,block_storage::CLOCK_COLUMNS),[kind,origin_key],|row| fence_rechecks::clock_row(row,0)).optional()?;
        let state = self
            .clock(kind, origin_key)
            .map(|(block, cleared)| (block.clone(), cleared));
        if sql != state {
            return Err(super::diverged(format_args!(
                "the clock of {kind} {origin_key} differs from the state's"
            )));
        }
        Ok(())
    }

    fn check_source_record(
        &self,
        conn: &Connection,
        kind: &str,
        origin_key: &str,
    ) -> rusqlite::Result<()> {
        let sql = conn
            .query_row(
                &format!(
                    "{} {} WHERE kind=?1 AND origin_key=?2",
                    super::STATE_CHECK,
                    select(0)
                ),
                [kind, origin_key],
                block_storage::decode,
            )
            .optional()?
            .and_then(|row| row.source_projection());
        let state = self
            .block(kind, origin_key)
            .and_then(StoredBlock::source_projection);
        if sql != state {
            return Err(super::diverged(format_args!(
                "the source of {kind} {origin_key} differs from the state's"
            )));
        }
        Ok(())
    }

    pub fn check_source(
        &self,
        conn: &Connection,
        kind: &str,
        origin_key: &str,
        provider: &str,
    ) -> rusqlite::Result<()> {
        if matches!(kind, "route" | "failure") {
            let identity =
                crate::route_identity::RouteIdentity::decode(origin_key).map_err(|_| {
                    super::diverged(format_args!("{kind} origin key {origin_key} is invalid"))
                })?;
            self.check_source_record(conn, kind, origin_key)?;
            if kind == "route" {
                let provider = identity.provider().unwrap_or(provider);
                self.check_source_record(
                    conn,
                    "provider",
                    &serde_json::json!([provider]).to_string(),
                )?;
            }
            return Ok(());
        }
        let parts = match kind {
            "account" | "provider" => 1,
            "credential" | "pool_billing" | "pool_rate" | "observation" => 2,
            "account_route" | "non_quota_route" | "transient_route" | "principal" => 3,
            "size" | "non_quota_size" => 4,
            _ => return Ok(()),
        };
        if serde_json::from_str::<Vec<serde_json::Value>>(origin_key)
            .map_or(true, |values| values.len() != parts)
        {
            return Err(super::diverged(format_args!(
                "{kind} origin key {origin_key} is invalid"
            )));
        }
        self.check_source_record(conn, kind, origin_key)?;
        if kind == "credential" {
            let prefix = format!("credential-quota:{origin_key}:");
            let upper = format!("credential-quota:{origin_key};");
            let prefix_bound = |value: &str| {
                let json = serde_json::to_string(value).expect("a string is valid JSON");
                format!("[{}", &json[..json.len() - 1])
            };
            let mut sql = conn
                .prepare_cached(&credential_quota_check_sql())?
                .query_map([prefix_bound(&prefix), prefix_bound(&upper)], |row| {
                    row.get::<_, String>(0)
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let mut state: Vec<_> = self
                .block_rows()
                .filter(|row| {
                    row.source_present
                        && row.block.kind == "account"
                        && row.fence_id().is_some_and(|id| id.starts_with(&prefix))
                })
                .map(|row| row.block.origin_key.clone())
                .collect();
            sql.sort();
            state.sort();
            if sql != state {
                return Err(super::diverged(
                    "credential quota holds differ from the state's",
                ));
            }
        }
        Ok(())
    }

    pub fn check_provider_rows(&self, conn: &Connection, provider: &str) -> rusqlite::Result<()> {
        if provider.is_empty() {
            let mut sql = conn
                .prepare_cached(&principal_clock_check_sql())?
                .query_map([provider], |row| {
                    let (block, cleared) = fence_rechecks::clock_row(row, 1)?;
                    let json: String = row.get(20)?;
                    let models: Vec<String> = serde_json::from_str(&json).map_err(|e| {
                        rusqlite::Error::FromSqlConversionFailure(
                            20,
                            rusqlite::types::Type::Text,
                            Box::new(e),
                        )
                    })?;
                    Ok((row.get::<_, i64>(0)?, block, cleared, models))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let mut state: Vec<_> = self.tables[0]
                .scoped(&provider_scope(provider))
                .filter_map(|(rowid, record)| match record {
                    Record::Block(row) if row.managed => Some((
                        rowid,
                        row.block.clone(),
                        row.cleared_at,
                        row.cleared_models.clone(),
                    )),
                    _ => None,
                })
                .collect();
            sql.sort_by_key(|row| row.0);
            state.sort_by_key(|row| row.0);
            if sql != state {
                return Err(super::diverged("principal clocks differ from the state's"));
            }
            return Ok(());
        }
        for (table, column) in [
            (0, "provider"),
            (4, "provider"),
            (5, "provider_key"),
            (6, "provider_id"),
        ] {
            if provider.is_empty() && table != 0 {
                continue;
            }
            self.compare_rows(
                conn,
                table,
                &provider_check_sql(table, column),
                [provider],
                self.tables[table].scoped(&provider_scope(provider)),
            )?;
        }
        if provider.is_empty() {
            return Ok(());
        }
        let fences: Vec<_> = self.tables[0]
            .scoped(&provider_scope(provider))
            .filter_map(|(_, record)| match record {
                Record::Block(row) if row.source_present && row.block.kind == "account" => {
                    row.fence_id()
                }
                _ => None,
            })
            .collect();
        let scopes: Vec<_> = fences
            .iter()
            .map(|id| serde_json::json!(["fence", id]).to_string())
            .collect();
        self.compare_rows(
            conn,
            2,
            &success_provider_check_sql(),
            [provider],
            scopes.iter().flat_map(|scope| self.tables[2].scoped(scope)),
        )
    }

    pub fn check_exclusions(
        &self,
        conn: &Connection,
        principal: &str,
        admission_id: &str,
    ) -> rusqlite::Result<()> {
        let mut sql: Vec<_> = conn
            .prepare_cached(&format!(
                "{} {} WHERE kind='principal' AND principal=?1 AND admission_id=?2",
                super::STATE_CHECK,
                select(0)
            ))?
            .query_map([principal, admission_id], block_storage::decode)?
            .collect::<rusqlite::Result<Vec<_>>>()?
            .into_iter()
            .filter_map(|row| row.source_projection())
            .collect();
        let mut state: Vec<_> = self.tables[0]
            .scoped(&exclusion_scope(principal, admission_id))
            .filter_map(|(_, record)| match record {
                Record::Block(row) => row.source_projection(),
                _ => None,
            })
            .collect();
        sql.sort_by_key(|row| row.rowid);
        state.sort_by_key(|row| row.rowid);
        if sql != state {
            return Err(super::diverged(
                "principal exclusions differ from the state's",
            ));
        }
        Ok(())
    }
}

impl StoredBlock {
    fn source_projection(&self) -> Option<Self> {
        if !self.source_present {
            return None;
        }
        let mut row = self.clone();
        // A source check and a clock check protect different inputs. A claim
        // moving a clock must not make unchanged source evidence look stale.
        row.block.lifetime = striatum_core::blocks::LifetimeClass::NonQuota;
        row.block.classified = false;
        row.block.next_recheck_at = 0;
        row.block.reset_check_at = None;
        row.block.last_claimed_at = None;
        row.block.claim_owner = None;
        row.block.claim_generation = 0;
        row.cleared_at = None;
        row.cleared_by = None;
        row.managed = false;
        row.cleared_models.clear();
        Some(row)
    }

    pub(crate) fn fence_id(&self) -> Option<String> {
        let key: Vec<String> = serde_json::from_str(&self.block.origin_key).ok()?;
        key.into_iter().next()
    }

    /// Whether this is an account's quota hold that a refusal of the login
    /// wrote. It ends with that refusal, whatever account the login has now.
    pub(crate) fn holds_quota_of(&self, credential_id: &str) -> bool {
        let refused = serde_json::json!([self.block.scope.provider, credential_id]).to_string();
        self.block.kind == "account"
            && self
                .fence_id()
                .is_some_and(|id| quota_hold_credential_key(&id) == Some(refused.as_str()))
    }

    fn account_fence(&self) -> Option<crate::AccountFenceRow> {
        if !self.source_present || self.block.kind != "account" {
            return None;
        }
        let Meta::Account(meta) = &self.meta else {
            return None;
        };
        let key: Vec<String> = serde_json::from_str(&self.block.origin_key).ok()?;
        Some(crate::AccountFenceRow {
            fence_id: key.first()?.clone(),
            provider: self.block.scope.provider.clone(),
            account_id: self.block.scope.account_id.clone()?,
            scope_json: meta.scope_json.clone(),
            fence_json: meta.fence_json.clone(),
            source: meta.source.clone(),
            observed_at: self.observed_at?,
            principal: meta.principal.clone(),
            admission_id: meta.admission_id.clone(),
            observation_id: self.observation_id.clone(),
            created_at: self.created_at?,
            cleared_at: None,
            cleared_reason: self.cleared_reason.clone(),
        })
    }

    fn route_fence(&self) -> Option<crate::AccountRouteFence> {
        let Meta::Route(meta) = &self.meta else {
            return None;
        };
        Some(crate::AccountRouteFence {
            provider: self.block.scope.provider.clone(),
            credential_id: self.block.scope.credential_id.clone()?,
            model: self.block.scope.model.clone()?,
            until_ms: self.deadline?.as_f64() as i64,
            decision_id: meta.decision_id.clone(),
            recorded_at: self.recorded_at?,
        })
    }

    fn size(&self) -> Option<crate::AccountSizeRefusal> {
        Some(crate::AccountSizeRefusal {
            provider: self.block.scope.provider.clone(),
            credential_id: self.block.scope.credential_id.clone()?,
            model: self.block.scope.model.clone()?,
            size_class: self.block.scope.size_class?.try_into().ok()?,
            expires_at: self.deadline?.as_f64() as i64,
            observed_at: self.observed_at?,
        })
    }

    fn entitlement(&self) -> Option<striatum_core::route_state_store::CredentialEntitlementFence> {
        if !self.source_present || self.block.kind != "credential" {
            return None;
        }
        let Meta::Credential(meta) = &self.meta else {
            return None;
        };
        Some(
            striatum_core::route_state_store::CredentialEntitlementFence {
                provider_id: self.block.scope.provider.clone(),
                credential_id: self.block.scope.credential_id.clone()?,
                code: self.code.clone()?,
                listing_fingerprint: self.listing_fingerprint.clone(),
                observed_at_ms: self.observed_at?,
                console_credit_micros_at_refusal: meta.console_credit_micros_at_refusal,
            },
        )
    }

    fn exclusion(&self) -> Option<crate::AccountExclusionRow> {
        if !self.source_present || self.block.kind != "principal" {
            return None;
        }
        let Meta::Principal(meta) = &self.meta else {
            return None;
        };
        Some(crate::AccountExclusionRow {
            principal: self.block.scope.principal.clone()?,
            admission_id: self.block.scope.admission_id.clone()?,
            credential_id: self.block.scope.credential_id.clone()?,
            runner_view_digest: meta.runner_view_digest.clone(),
            roster_view_digest: meta.roster_view_digest.clone(),
            observation_id: self.observation_id.clone(),
            recorded_at: self.recorded_at?,
        })
    }
}

fn load_select(table: usize) -> String {
    if table == 0 {
        format!("{} WHERE {}", select(table), block_storage::HELD_SQL)
    } else {
        select(table)
    }
}

fn principal_clock_check_sql() -> String {
    format!("{} SELECT rowid,{},cleared_models FROM block WHERE provider=?1 AND is_origin=1 AND managed=1 AND (cleared_by IS NULL OR cleared_by='kept') AND (source_present=1 OR kind='observation')",super::STATE_CHECK,block_storage::CLOCK_COLUMNS)
}

fn provider_check_sql(table: usize, column: &str) -> String {
    let held = if table == 0 {
        format!(" AND {}", block_storage::HELD_SQL)
    } else {
        String::new()
    };
    format!(
        "{} {} WHERE {column}=?1{held}",
        super::STATE_CHECK,
        select(table)
    )
}

fn success_provider_check_sql() -> String {
    format!("{} {} WHERE fence_id IN (SELECT json_extract(origin_key,'$[0]') FROM block INDEXED BY block_held_provider WHERE {} AND kind='account' AND provider=?1 AND source_present=1)",super::STATE_CHECK,select(2),block_storage::HELD_SQL)
}

fn credential_quota_check_sql() -> String {
    format!("{} SELECT origin_key FROM block INDEXED BY block_held_identity WHERE {} AND kind='account' AND origin_key>=?1 AND origin_key<?2 AND source_present=1 ORDER BY origin_key",super::STATE_CHECK,block_storage::HELD_SQL)
}

fn select(table: usize) -> String {
    match table {
        0 => block_storage::select(),
        1 => "SELECT rowid,json_array(owner,kind,origin_key),owner,kind,origin_key,evidence,evidence_at,claimed_at,claim_generation FROM probe_authorization".into(),
        2 => "SELECT rowid,json_array(fence_id,pool_key_json),fence_id,pool_key_json,evidence_at,healed_at FROM success_proof".into(),
        3 => "SELECT rowid,json_array(kind,origin_key,evidence) FROM retirement_tombstone".into(),
        4 => format!("SELECT rowid,json_array(provider,credential_id),provider,credential_id,last_used_at,{} FROM pool_key_state", crate::future_times::pool_ordering_latest_sql()),
        5 => "SELECT rowid,json_array(provider_key),provider_key,NULL,NULL,quota_pressure,NULL,last_error FROM provider_cooldown_state".into(),
        6 => "SELECT rowid,identity_key,provider_id,route_key,capacity_key,NULL,NULL,quota_pressure,latency_ema_ms,success_ema,NULL,NULL,last_error,NULL,0,model_id,variant,1 FROM model_route_state".into(),
        7 => "SELECT rowid,json_array(provider,credential_id,model),provider,credential_id,model,listing_fingerprint,code,observed_at FROM account_eligibility".into(),
        MODEL_RETIRED_TABLE => "SELECT rowid,json_array(provider,model),provider,model,observed_at_ms,provider_code,status,replacement FROM model_retired_block".into(),
        MODEL_RETIRED_EVENT_TABLE => "SELECT rowid,json_array(principal,event_id),observation_id,bound FROM model_retired_event".into(),
        _ => unreachable!("unknown captured block table"),
    }
}

#[cfg(any(test, feature = "test-support"))]
fn legacy_route_select_on_missing_identity<'a>(
    conn: &'a Connection,
    prepared: rusqlite::Result<rusqlite::Statement<'a>>,
    table: usize,
    marker: &str,
    predicate: &str,
) -> rusqlite::Result<rusqlite::Statement<'a>> {
    match prepared {
        Err(error) if table == 6 && error.to_string().contains("no such column: identity_key") => {
            // Differential tests open old schemas without upgrading the fixture.
            conn.prepare(&format!("{marker} SELECT rowid,json_array(route_key),provider_id,route_key,capacity_key,NULL,NULL,quota_pressure,latency_ema_ms,success_ema,NULL,NULL,last_error,NULL,0,model_id,variant,0 FROM model_route_state {predicate}"))
        }
        other => other,
    }
}

fn decode(table: usize, row: &Row<'_>) -> rusqlite::Result<(i64, String, Option<Arc<Record>>)> {
    let rowid = row.get(0)?;
    if table == 0 {
        let block = block_storage::decode(row)?;
        let key = serde_json::json!([block.block.kind, block.block.origin_key]).to_string();
        return Ok((
            rowid,
            key,
            block.held().then(|| Arc::new(Record::Block(block))),
        ));
    }
    let key: String = row.get(1)?;
    let record = match table {
        1 => Record::Authorization(ProbeAuthorization {
            owner: row.get(2)?,
            kind: row.get(3)?,
            origin_key: row.get(4)?,
            evidence: row.get(5)?,
            evidence_at: row.get(6)?,
            claimed_at: row.get(7)?,
            claim_generation: row.get(8)?,
        }),
        2 => Record::Success(SuccessPool {
            fence_id: row.get(2)?,
            pool_key_json: row.get(3)?,
            evidence_at: row.get(4)?,
            healed_at: row.get(5)?,
        }),
        3 => return Ok((rowid, key, None)),
        4 => Record::Pool(PoolTelemetry {
            provider: row.get(2)?,
            credential_id: row.get(3)?,
            last_used_at: row.get(4)?,
            latest_ordering_at: row.get(5)?,
        }),
        5 => Record::Provider(ProviderTelemetry {
            provider_key: row.get(2)?,
            quota_pressure: row.get(5)?,
            last_error: row.get(7)?,
        }),
        6 => Record::Route {
            provider: row.get(2)?,
            row: RouteTelemetry {
                identity: if row.get::<_, bool>(17)? {
                    Some(crate::route_identity::RouteIdentity::decode(&key)?)
                } else {
                    None
                },
                route_key: row.get(3)?,
                capacity_key: row.get(4)?,
                model_id: row.get(15)?,
                variant: row.get(16)?,
                quota_pressure: row.get(7)?,
                latency_ema_ms: row.get(8)?,
                success_ema: row.get(9)?,
                last_error: row.get(12)?,
            },
        },
        7 => Record::Eligibility(crate::AccountEligibilityFact {
            provider: row.get(2)?,
            credential_id: row.get(3)?,
            model: row.get(4)?,
            listing_fingerprint: row.get(5)?,
            code: row.get(6)?,
            observed_at: row.get(7)?,
        }),
        MODEL_RETIRED_TABLE => Record::ModelRetired(ModelRetirement {
            provider: row.get(2)?,
            model: row.get(3)?,
            observed_at_ms: row.get(4)?,
            provider_code: row.get(5)?,
            status: row.get(6)?,
            replacement: row.get(7)?,
        }),
        MODEL_RETIRED_EVENT_TABLE => Record::ModelRetiredEvent(ModelRetirementReceipt {
            observation_id: row.get(2)?,
            bound: row.get(3)?,
        }),
        _ => unreachable!("unknown captured block table"),
    };
    Ok((rowid, key, Some(Arc::new(record))))
}

#[derive(Clone, Debug)]
struct BlockChange {
    table: usize,
    rowid: i64,
    key: String,
    record: Option<Arc<Record>>,
    retained_billing: Option<retained_billing::Evidence>,
}

#[derive(Clone, Debug, Default)]
pub struct BlockRows(Vec<BlockChange>);

pub(crate) fn read_back(conn: &Connection, captured: &[(u8, i64)]) -> rusqlite::Result<BlockRows> {
    let mut rows = Vec::new();
    let mut seen = std::collections::HashSet::new();
    for &(table, rowid) in captured {
        let table = usize::from(table);
        if !seen.insert((table, rowid)) {
            continue;
        }
        super::READ_BACKS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let statement = format!(
            "{} {} WHERE rowid=?1",
            super::MAINTENANCE_READ,
            select(table)
        );
        let prepared = conn.prepare(&statement);
        #[cfg(any(test, feature = "test-support"))]
        let prepared = legacy_route_select_on_missing_identity(
            conn,
            prepared,
            table,
            super::MAINTENANCE_READ,
            "WHERE rowid=?1",
        );
        let mut change = BlockChange {
            table,
            rowid,
            key: String::new(),
            record: None,
            retained_billing: None,
        };
        prepared?
            .query_row([rowid], |row| {
                if table == 0 {
                    let block = block_storage::decode(row)?;
                    change.key =
                        serde_json::json!([block.block.kind, block.block.origin_key]).to_string();
                    if block.held() {
                        change.record = Some(Arc::new(Record::Block(block)));
                    } else {
                        change.retained_billing = retained_billing::Evidence::from_block(&block);
                    }
                } else {
                    (_, change.key, change.record) = decode(table, row)?;
                }
                Ok(())
            })
            .optional()?;
        rows.push(change);
    }
    Ok(BlockRows(rows))
}

#[cfg(any(test, feature = "test-support"))]
pub(super) fn reviewed_exempt_reads() -> Vec<String> {
    let mark = super::STATE_CHECK;
    let mut reads=vec![
        format!("{mark} {} WHERE kind=?1 AND origin_key=?2",select(0)),
        format!("{mark} SELECT {} FROM block WHERE kind=?1 AND origin_key=?2 AND is_origin=1 AND managed=1 AND (cleared_by IS NULL OR cleared_by='kept') AND (source_present=1 OR kind='observation')",block_storage::CLOCK_COLUMNS),
        credential_quota_check_sql(),
        principal_clock_check_sql(),
        success_provider_check_sql(),
        format!("{mark} {} WHERE kind='principal' AND principal=?1 AND admission_id=?2",select(0)),
    ];
    reads.extend(
        [
            (0, "provider"),
            (4, "provider"),
            (5, "provider_key"),
            (6, "provider_id"),
        ]
        .map(|(table, column)| provider_check_sql(table, column)),
    );
    reads
}

impl BlockRows {
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}
#[cfg(test)]
mod tests;
