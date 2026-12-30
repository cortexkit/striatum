//! Sweep-private repairs to durable block records. No operation writes SQL.
use super::*;
use crate::block_storage::{AccountMeta, Deadline};
use striatum_core::blocks::LifetimeClass;

/// A repair retained only by the private state of one evaluation sweep.
pub enum DryRunRepair {
    ClearFence(String, String),
    ClearHeld(crate::AccountFenceRow, String),
    ClearCredential(String, String),
    Classify(String, String, bool),
    InsertFence(crate::AccountPoolFenceRow),
}

impl BlockState {
    /// Correct the times in a private account capture when one of its blocks
    /// came from a clock ahead of `now`. Provider reset times are not local
    /// clock evidence and are left alone.
    pub fn pull_back_future_times(&mut self, now: i64) -> striatum_core::RouteStateResult<()> {
        use crate::future_times::{block_ahead, pull_back_block, CLOCK_SKEW_MS};

        if !self.has_future_times(now) {
            return Ok(());
        }
        // The ordinary correction first registers any pending source clocks.
        self.sync_private_clocks(now).map_err(crate::err)?;
        let rows: Vec<_> = self
            .block_rows()
            .filter(|row| block_ahead(row, now))
            .cloned()
            .collect();
        for mut row in rows {
            pull_back_block(&mut row, now)?;
            self.replace_captured_block(row);
        }

        let latest = now.saturating_add(CLOCK_SKEW_MS);
        for table in [1, 2, 4, 7, MODEL_RETIRED_TABLE] {
            let updates: Vec<_> = self.tables[table]
                .rows
                .iter()
                .filter_map(|(id, (key, record))| {
                    let updated = match record.as_ref() {
                        Record::Authorization(row)
                            if row.evidence_at.max(row.claimed_at) > latest =>
                        {
                            let mut row = row.clone();
                            row.evidence_at = row.evidence_at.min(now);
                            row.claimed_at = row.claimed_at.min(now);
                            Record::Authorization(row)
                        }
                        Record::Success(row) if row.evidence_at.max(row.healed_at) > latest => {
                            let mut row = row.clone();
                            row.evidence_at = row.evidence_at.min(now);
                            row.healed_at = row.healed_at.min(now);
                            Record::Success(row)
                        }
                        Record::Pool(row)
                            if match row.latest_ordering_at {
                                SqlValue::Integer(at) => at > latest,
                                SqlValue::Real(at) => at.as_f64() > latest as f64,
                                _ => false,
                            } =>
                        {
                            let mut row = row.clone();
                            row.latest_ordering_at = SqlValue::Integer(now);
                            if match row.last_used_at {
                                SqlValue::Integer(at) => at > now,
                                SqlValue::Real(at) => at.as_f64() > now as f64,
                                _ => false,
                            } {
                                row.last_used_at = SqlValue::Integer(now);
                            }
                            Record::Pool(row)
                        }
                        Record::Eligibility(row) if row.observed_at > latest => {
                            let mut row = row.clone();
                            row.observed_at = now;
                            Record::Eligibility(row)
                        }
                        Record::ModelRetired(row) if row.observed_at_ms > latest => {
                            let mut row = row.clone();
                            row.observed_at_ms = now;
                            Record::ModelRetired(row)
                        }
                        _ => return None,
                    };
                    Some((*id, key.clone(), Some(Arc::new(updated))))
                })
                .collect();
            for (id, key, record) in updates {
                self.tables[table].put(id, key, record);
            }
        }
        Ok(())
    }

    /// Project the clock reconciliation onto a private capture, without
    /// retiring evidence or registering a clock in the store.
    pub(crate) fn sync_private_clocks(&mut self, now: i64) -> rusqlite::Result<()> {
        if !self.enabled() {
            return Ok(());
        }
        let retiring = fence_rechecks::clock_retirements(self, now);
        let authorizations: Vec<_> = self
            .rows(1)
            .filter_map(|(id, record)| match record {
                Record::Authorization(row)
                    if fence_rechecks::retires_authorization(&retiring, row) =>
                {
                    Some(id)
                }
                _ => None,
            })
            .collect();
        for id in authorizations {
            self.tables[1].remove(id);
        }
        for origin in retiring {
            if let Some(id) = self
                .block(&origin.kind, &origin.origin_key)
                .map(|row| row.rowid)
            {
                self.tables[0].remove(id);
            }
        }

        // Retiring a covering provider wall can reveal a route's own block.
        // Register clocks against the resulting source view.
        let view = self.view_origins_in_scan_order();
        for origin in &view {
            let Some(mut row) = self.block(&origin.kind, &origin.origin_key).cloned() else {
                return Err(crate::block_state::diverged(
                    "source missing while registering its clock",
                ));
            };
            if row.managed {
                continue;
            }
            let (quota, next, reset) = fence_rechecks::registration_schedule(origin, &row.block);
            row.block.lifetime = LifetimeClass::from_quota(quota);
            row.block.classified = false;
            row.block.next_recheck_at = next;
            row.block.reset_check_at = reset
                .map(|at| {
                    if at.fract() == 0.0 && at >= i64::MIN as f64 && at < i64::MAX as f64 {
                        Ok(at as i64)
                    } else {
                        Err(rusqlite::Error::InvalidColumnType(
                            15,
                            "reset_check_at".into(),
                            rusqlite::types::Type::Real,
                        ))
                    }
                })
                .transpose()?;
            row.block.claim_owner = None;
            row.managed = true;
            row.cleared_at = None;
            row.cleared_by = None;
            self.replace_captured_block(row);
        }
        let live: std::collections::HashSet<_> = view
            .iter()
            .map(|origin| (origin.kind.as_str(), origin.origin_key.as_str()))
            .collect();
        let obsolete: Vec<_> = self
            .block_rows()
            .filter(|row| {
                row.managed
                    && row.is_origin
                    && row.block.kind != "observation"
                    && !live.contains(&(row.block.kind.as_str(), row.block.origin_key.as_str()))
            })
            .cloned()
            .collect();
        for mut row in obsolete {
            let block = &mut row.block;
            row.managed = false;
            block.claim_owner = None;
            block.last_claimed_at = None;
            block.claim_generation = 0;
            self.replace_captured_block(row);
        }
        Ok(())
    }

    fn replace_captured_block(&mut self, row: StoredBlock) {
        let key = serde_json::json!([row.block.kind, row.block.origin_key]).to_string();
        self.tables[0].put(
            row.rowid,
            key,
            row.held().then(|| Arc::new(Record::Block(row))),
        );
    }

    fn edit_blocks(&mut self, mut edit: impl FnMut(&mut StoredBlock)) {
        let rows: Vec<_> = self.block_rows().cloned().collect();
        for mut row in rows {
            let before = row.clone();
            edit(&mut row);
            if before != row {
                self.put_private(row);
            }
        }
    }

    fn put_private(&mut self, mut row: StoredBlock) {
        if row.source_order == 0 {
            row.source_order = self
                .block_rows()
                .filter(|prior| prior.source_present && prior.block.kind == row.block.kind)
                .map(|prior| prior.source_order)
                .max()
                .unwrap_or(0)
                + 1;
        }
        let key = serde_json::json!([row.block.kind, row.block.origin_key]).to_string();
        if let Some(rowid) = self.tables[0].keys.get(&key) {
            row.rowid = *rowid;
        } else if row.rowid == 0 {
            row.rowid = self.tables[0]
                .rows
                .iter()
                .map(|(id, _)| *id)
                .max()
                .unwrap_or(0)
                + 1;
        }
        // Apply the same `HELD_SQL` filter as the SQL load so a what-if repair
        // that removes a source also removes its recheck schedule from the view.
        self.tables[0].put(
            row.rowid,
            key,
            row.held().then(|| Arc::new(Record::Block(row))),
        );
    }

    /// A credential keeps the first classification made within the sweep.
    pub fn dry_run_repair(
        &mut self,
        repair: DryRunRepair,
        now: i64,
    ) -> striatum_core::RouteStateResult<bool> {
        match repair {
            DryRunRepair::ClearFence(id, _) => self.edit_blocks(|row| {
                if row.block.kind == "account" && row.fence_id().as_deref() == Some(&id) {
                    row.source_present = false;
                }
            }),
            DryRunRepair::ClearHeld(row, reason) => {
                return self.dry_run_repair(DryRunRepair::ClearFence(row.fence_id, reason), now)
            }
            DryRunRepair::ClearCredential(provider, credential) => self.edit_blocks(|row| {
                if row.block.kind == "credential"
                    && row.block.scope.provider == provider
                    && row.block.scope.credential_id.as_deref() == Some(&credential)
                {
                    row.source_present = false;
                }
            }),
            DryRunRepair::Classify(provider, credential, quota) => {
                let Some(mut block) = self.blocks(now)?.blocks.into_iter().find(|block| {
                    block.kind == "credential"
                        && block.scope.provider == provider
                        && block.scope.credential_id.as_deref() == Some(&credential)
                }) else {
                    return Ok(false);
                };
                if !block.classified {
                    block.classified = true;
                    block.lifetime = LifetimeClass::from_quota(quota);
                    block.next_recheck_at =
                        block
                            .next_recheck_at
                            .min(block.evidence_at.saturating_add(if quota {
                                900_000
                            } else {
                                3_600_000
                            }));
                }
                let class = block.lifetime == LifetimeClass::Quota;
                let mut row = self
                    .block(&block.kind, &block.origin_key)
                    .expect("an effective credential has a source record")
                    .clone();
                row.cleared_models = std::mem::take(&mut block.cleared_models);
                row.block = block;
                row.managed = true;
                row.cleared_at = None;
                row.cleared_by = None;
                self.put_private(row);
                return Ok(class);
            }
            DryRunRepair::InsertFence(fence) => {
                let evidence = &fence.evidence;
                let json: serde_json::Value =
                    serde_json::from_str(&evidence.fence_json).map_err(crate::err)?;
                let mut row = StoredBlock::from_origin(ViewOrigin {
                    kind: "account".into(),
                    origin_key: serde_json::json!([evidence.fence_id]).to_string(),
                    provider: evidence.provider.clone(),
                    account_id: Some(evidence.account_id.clone()),
                    credential_id: None,
                    model: None,
                    size_class: None,
                    principal: None,
                    admission_id: None,
                    evidence: evidence.fence_json.clone(),
                    evidence_at: evidence.observed_at.min(evidence.created_at),
                    quota: Some(true),
                    deadline: None,
                    reset_at: json
                        .pointer("/reset/at_ms")
                        .and_then(|value| value.as_f64()),
                    rate_limit_retry: false,
                })
                .map_err(crate::err)?;
                row.observation_id = evidence.observation_id.clone();
                row.pool_key_json = fence
                    .pool_key
                    .as_ref()
                    .map(serde_json::to_string)
                    .transpose()
                    .map_err(crate::err)?;
                row.observed_at = Some(evidence.observed_at);
                row.created_at = Some(evidence.created_at);
                row.cleared_reason = evidence.cleared_reason.clone();
                row.recovery_set_json =
                    Some(serde_json::to_string(&fence.recovery_set).map_err(crate::err)?);
                row.meta = Meta::Account(AccountMeta {
                    scope_json: evidence.scope_json.clone(),
                    fence_json: evidence.fence_json.clone(),
                    source: evidence.source.clone(),
                    principal: evidence.principal.clone(),
                    admission_id: evidence.admission_id.clone(),
                });
                self.put_private(row);
            }
        }
        Ok(false)
    }

    pub fn dry_run_clear_size(&mut self, fact: &crate::AccountSizeRefusal) {
        self.edit_blocks(|row| {
            if row.block.kind == "size"
                && row.block.scope.provider == fact.provider
                && row.block.scope.credential_id.as_deref() == Some(&fact.credential_id)
                && row.block.scope.model.as_deref() == Some(&fact.model)
                && row.block.scope.size_class == Some(i64::from(fact.size_class))
                && row.observed_at.is_some_and(|at| at <= fact.observed_at)
            {
                row.source_present = false;
            }
        });
    }

    pub fn dry_run_clear_routes(&mut self, provider: &str, credential: &str, before: i64) {
        self.edit_blocks(|row| {
            if row.block.kind == "account_route"
                && row.block.scope.provider == provider
                && row.block.scope.credential_id.as_deref() == Some(credential)
                && row
                    .last_reported_at
                    .or(row.recorded_at)
                    .is_some_and(|at| at < before)
            {
                row.source_present = false;
            }
        });
    }

    /// Clear only the named model's route evidence of `kind` whose latest report time
    /// (or recorded time when unreported) is strictly before the cutoff.
    pub fn dry_run_clear_route(
        &mut self,
        kind: &str,
        provider: &str,
        credential: &str,
        model: &str,
        before: i64,
    ) {
        self.edit_blocks(|row| {
            if row.block.kind == kind
                && row.block.scope.provider == provider
                && row.block.scope.credential_id.as_deref() == Some(credential)
                && row.block.scope.model.as_deref() == Some(model)
                && row
                    .last_reported_at
                    .or(row.recorded_at)
                    .is_some_and(|at| at < before)
            {
                row.source_present = false;
            }
        });
    }

    pub fn dry_run_reconcile_route(&mut self, fence: &crate::AccountRouteFence, until: i64) {
        self.edit_blocks(|row| {
            if row.block.kind == "account_route"
                && row.block.scope.provider == fence.provider
                && row.block.scope.credential_id.as_deref() == Some(&fence.credential_id)
                && row.block.scope.model.as_deref() == Some(&fence.model)
            {
                let prior = row.block.clone();
                row.deadline = Some(Deadline::Integer(until));
                row.reset_at = Some((until as f64).into());
                row.block.evidence = serde_json::json!([
                    row.wall_class,
                    until,
                    row.last_reported_at.or(row.recorded_at)
                ])
                .to_string();
                if row.block.evidence != prior.evidence {
                    let origin = row.origin();
                    let clocks = BTreeMap::from([(
                        (prior.kind.clone(), prior.origin_key.clone()),
                        (prior, row.cleared_at),
                    )]);
                    if let Ok(mut loaded) =
                        fence_rechecks::derive_blocks(clocks, &[], [origin], i64::MIN)
                    {
                        if let Some(block) = loaded.blocks.pop() {
                            row.block = block;
                            row.cleared_at = None;
                            row.cleared_by = None;
                            row.cleared_models.clear();
                        }
                    }
                }
            }
        });
    }

    pub fn dry_run_pool_billing_listing(
        &mut self,
        wall: &crate::PoolBillingWall,
        adopt: Option<&str>,
    ) {
        if let Some(mut row) = self
            .source_record("pool_billing", &wall.origin_key)
            .cloned()
        {
            if let Some(fingerprint) = adopt {
                row.listing_fingerprint = Some(fingerprint.to_owned());
            } else {
                row.source_present = false;
            }
            self.put_private(row);
        }
    }

    pub fn dry_run_listing(
        &mut self,
        listings: Option<&[(String, String)]>,
        changes: &[(String, String, Option<String>)],
    ) {
        self.edit_blocks(|row| {
            if row.block.kind != "credential" {
                return;
            }
            if let Some((_, _, fingerprint)) = changes.iter().find(|(provider, id, _)| {
                *provider == row.block.scope.provider
                    && row.block.scope.credential_id.as_deref() == Some(id)
            }) {
                if fingerprint.is_none() {
                    row.source_present = false;
                } else {
                    row.listing_fingerprint = fingerprint.clone();
                }
            }
        });
        if let Some(listings) = listings {
            let gone: Vec<_> = self
                .rows(7)
                .filter_map(|(id, record)| match record {
                    Record::Eligibility(row)
                        if !row.listing_fingerprint.as_ref().is_some_and(|fp| {
                            listings.contains(&(row.credential_id.clone(), fp.clone()))
                        }) =>
                    {
                        Some(id)
                    }
                    _ => None,
                })
                .collect();
            for id in gone {
                self.tables[7].remove(id);
            }
        }
    }
}
