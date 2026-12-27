//! One report claim and all its durable effects share the connection transaction.

use super::*;
use crate::route_identity::RouteIdentity;
use crate::usage_measurements::{floored_i64, stored_output_tokens, stored_token_count};
use striatum_core::{route_state_store::CredentialRefusal, CapacityId, RouteId, RouteOutcome};

#[derive(Clone, Default)]
pub struct V1ReportEffects {
    /// Identity-free route telemetry for a module that owns its credentials.
    pub route_state: Option<(
        String,
        String,
        striatum_core::route_state_store::RouteStateUpdate,
    )>,
    /// Explicit serving credential from the report, before identity fallback.
    pub reported_credential: Option<String>,
    /// Rejected and unknown outcomes do not settle a decision's probe.
    pub preserve_probe: bool,
    pub quota_scope: Option<crate::QuotaSuccessScope>,
    pub route_fence: Option<AccountRouteFence>,
    pub non_quota_route_fence: Option<AccountRouteFence>,
    pub eligibility: Option<AccountEligibilityFact>,
    pub credential_refusal: Option<(CredentialRefusal, Option<String>)>,
    pub console_credit_micros_at_refusal: Option<i64>,
    pub size_refusal: Option<AccountSizeRefusal>,
    pub non_quota_size_refusal: Option<AccountSizeRefusal>,
    pub lift_credential: Option<(String, String)>,
}

#[derive(Clone)]
pub struct V1ReportUsage {
    pub observation: UsageObservation,
    /// The task that the usage counts for, as the decision's binding names it.
    pub task: Option<TaskAttribution>,
    pub tier_applied: Option<String>,
    pub tier_served: Option<String>,
    pub cost: Option<f64>,
    /// Whether the token totals settle `cost`. They don't when some calls of the
    /// run may have cost more than others; such a cost stays an estimate even for
    /// a service level that the provider reported.
    pub cost_is_certain: bool,
}

/// The committed answer and whether the delivery already existed. The
/// duplicate flag is decided inside the transaction that stores the delivery:
/// if a `(decision_id, delivery_key)` row already stands, its stored answer is
/// returned as a duplicate; otherwise the delivery is inserted as new.
pub struct V1ReportOutcome {
    pub recorded: V1Recorded,
    pub duplicate: bool,
}

impl SqliteRouteStateStore {
    /// `None` is a conflict. Run-attributed retries return the standing answer
    /// regardless of their new body; the other identities compare canonical bodies.
    pub fn v1_commit_report(
        &self,
        decision_id: &str,
        delivery_key: &str,
        report_id: &str,
        recorded: &V1Recorded,
        outcome: RouteOutcome,
        error: Option<&str>,
        failed: bool,
        effects: &V1ReportEffects,
        usage: Option<&V1ReportUsage>,
        reconcile: impl FnMut(&AccountTx<'_>) -> RouteStateResult<()> + Send + 'static,
        now: i64,
    ) -> RouteStateResult<Option<V1Recorded>> {
        // Its continuation use runs SQL alone; the module reports through
        // `v1_commit_report_with_continuation` with its state.
        self.refuse_state_blind_admission_write("v1_commit_report")?;
        self.v1_commit_report_with_continuation(
            decision_id,
            delivery_key,
            report_id,
            recorded,
            outcome,
            error,
            failed,
            effects,
            usage,
            reconcile,
            |account, _, decision_id, now| account.use_continuation(decision_id, now),
            now,
        )
        .map(|outcome| outcome.map(|outcome| outcome.recorded))
    }

    /// Read a committed answer by its delivery key. A miss is only a hint: the
    /// writer must check again before it accepts a new delivery.
    pub fn v1_report_delivery(
        &self,
        decision_id: &str,
        delivery_key: &str,
    ) -> RouteStateResult<Option<V1Recorded>> {
        self.store
            .with_conn(|conn| report_delivery(conn, decision_id, delivery_key))
            .map_err(err)
    }

    /// As [`Self::v1_commit_report`], with the first accepted report's
    /// continuation use delegated to `use_continuation`. It receives the
    /// writer's opaque working state, so the module can keep its in-memory
    /// admission state in step with the rows that use changes.
    #[allow(clippy::too_many_arguments)]
    pub fn v1_commit_report_with_continuation(
        &self,
        decision_id: &str,
        delivery_key: &str,
        report_id: &str,
        recorded: &V1Recorded,
        outcome: RouteOutcome,
        error: Option<&str>,
        failed: bool,
        effects: &V1ReportEffects,
        usage: Option<&V1ReportUsage>,
        // Both may run again if the writer re-runs the report's batch.
        mut reconcile: impl FnMut(&AccountTx<'_>) -> RouteStateResult<()> + Send + 'static,
        mut use_continuation: impl FnMut(
                &AccountTx<'_>,
                Option<&mut (dyn crate::AccountWorkingState + 'static)>,
                &str,
                i64,
            ) -> RouteStateResult<()>
            + Send
            + 'static,
        now: i64,
    ) -> RouteStateResult<Option<V1ReportOutcome>> {
        let decision_id = decision_id.to_owned();
        let delivery_key = delivery_key.to_owned();
        let report_id = report_id.to_owned();
        let recorded = recorded.clone();
        let error = error.map(str::to_owned);
        let effects = effects.clone();
        let usage = usage.cloned();
        let mut command =
            move |account: &AccountTx<'_>,
                  state: Option<&mut (dyn crate::AccountWorkingState + 'static)>| {
                let decision_id = decision_id.as_str();
                let delivery_key = delivery_key.as_str();
                let report_id = report_id.as_str();
                let error = error.as_deref();
                let effects = &effects;
                let usage = usage.as_ref();
                let tx = account.conn;
                (|| -> rusqlite::Result<Option<V1ReportOutcome>> {
                    let standing = report_delivery(tx, decision_id, delivery_key)?;
                    if let Some(standing) = standing {
                        return Ok(standing
                            .matches_report_delivery(delivery_key, &recorded.body_json)
                            .then_some(V1ReportOutcome {
                                recorded: standing,
                                duplicate: true,
                            }));
                    }
                    let incompatible: bool = if delivery_key == "usage"
                        || delivery_key == "outcome"
                        || delivery_key.starts_with("run:")
                    {
                        tx.query_row(
                            "SELECT EXISTS(SELECT 1 FROM routing_v1_report_delivery
                     WHERE decision_id=?1 AND ((?2='usage' AND delivery_key!='usage')
                         OR (?2!='usage' AND delivery_key='usage')))",
                            params![decision_id, delivery_key],
                            |row| row.get(0),
                        )?
                    } else {
                        false
                    };
                    if incompatible {
                        return Ok(None);
                    }
                    tx.execute(
                        "INSERT INTO routing_v1_report_delivery VALUES (?1,?2,?3,?4,?5,?6)",
                        params![
                            decision_id,
                            delivery_key,
                            report_id,
                            recorded.body_json,
                            recorded.answer_json,
                            now
                        ],
                    )?;
                    let first = tx.execute(
                        "INSERT INTO routing_v1_report VALUES (?1,?2,?3,?4,?5)
                 ON CONFLICT(decision_id) DO NOTHING",
                        params![
                            decision_id,
                            report_id,
                            recorded.body_json,
                            recorded.answer_json,
                            now
                        ],
                    )? == 1;
                    if first {
                        use_continuation(account, state, decision_id, now).map_err(sql_error)?;
                        let settle = account
                            .probe_report_matches(
                                decision_id,
                                effects.reported_credential.as_deref(),
                                effects.preserve_probe,
                            )
                            .map_err(sql_error)?;
                        if settle {
                            apply_account_effects(account, effects, now)?;
                        }
                        if settle && failed {
                            account
                                .fail_authorized_probe(
                                    decision_id,
                                    now,
                                    striatum_core::fence_lifetimes::probe_is_inconclusive(
                                        outcome, error,
                                    ),
                                )
                                .map_err(sql_error)?;
                        } else if settle
                            && striatum_core::fence_lifetimes::probe_is_inconclusive(outcome, error)
                        {
                            let (provider, model) = decision_route(&tx, decision_id)?;
                            if let (Some(provider), Some(model)) = (provider, model) {
                                account
                                    .release_inconclusive_probe(decision_id, &provider, &model, now)
                                    .map_err(sql_error)?;
                            }
                        }
                        if settle {
                            reconcile(account).map_err(sql_error)?;
                        }
                        if failed {
                            tx.execute(
                                crate::routing_v1::END_DECISION_AFFINITY_SQL,
                                params![decision_id, now],
                            )?;
                        }
                        report_outcome(&tx, decision_id, outcome, error, now)?;
                    }
                    // Core can reuse one routing decision for several runs, and each
                    // run reports separately under a `run:` delivery key. Each new
                    // delivery settles that run's own test request, so healing keys on
                    // the delivery rather than on the decision's first recorded outcome.
                    if outcome == RouteOutcome::Completed && !effects.preserve_probe {
                        account
                            .heal_report_run(
                                decision_id,
                                delivery_key.strip_prefix("run:"),
                                effects,
                                first,
                                now,
                            )
                            .map_err(sql_error)?;
                    }
                    if let Some(usage) = usage {
                        insert_usage(tx, usage)?;
                    }
                    #[cfg(test)]
                    report_crash("before_commit");
                    Ok(Some(V1ReportOutcome {
                        recorded: recorded.clone(),
                        duplicate: false,
                    }))
                })()
                .map_err(err)
            };
        let result = if self.is_private_account_copy() {
            self.account_command(AccountCommandKind::Report, move |account| {
                command(account, None)
            })?
        } else {
            self.enqueue_account_state_command(AccountCommandKind::Report, command)?
                .wait()?
        };
        #[cfg(test)]
        report_crash("after_commit");
        Ok(result)
    }

    /// Store a usage row for the task that the ledger row of `decision_id` names,
    /// for tests that need rows without a whole report.
    #[cfg(any(test, feature = "test-support"))]
    pub fn seed_report_usage(
        &self,
        observation: &UsageObservation,
        decision_id: &str,
    ) -> RouteStateResult<bool> {
        self.store
            .with_conn(|conn| {
                let task = conn
                    .query_row(
                        "SELECT task_id, COALESCE(consumer, selected_workload, target_agent)
                         FROM model_route_decisions WHERE id=?1 AND task_id IS NOT NULL",
                        [decision_id],
                        |row| {
                            Ok(TaskAttribution {
                                task_id: row.get(0)?,
                                workload: row.get(1)?,
                            })
                        },
                    )
                    .optional()?;
                let usage = V1ReportUsage {
                    observation: observation.clone(),
                    task,
                    tier_applied: None,
                    tier_served: None,
                    cost: None,
                    cost_is_certain: false,
                };
                insert_usage(conn, &usage)
            })
            .map_err(err)
    }
}

fn report_delivery(
    conn: &rusqlite::Connection,
    decision_id: &str,
    delivery_key: &str,
) -> rusqlite::Result<Option<V1Recorded>> {
    conn.query_row(
        "SELECT body_json, answer_json FROM routing_v1_report_delivery WHERE decision_id=?1 AND delivery_key=?2",
        params![decision_id, delivery_key],
        |row| Ok(V1Recorded { body_json: row.get(0)?, answer_json: row.get(1)? }),
    ).optional()
}

impl V1Recorded {
    /// A run-keyed retry always returns the first answer for that run. Other
    /// keys accept only an identical canonical body.
    pub fn matches_report_delivery(&self, delivery_key: &str, body_json: &str) -> bool {
        delivery_key.starts_with("run:") || self.body_json == body_json
    }
}

/// A provider's refusal for a usage window in which the account's last reading
/// showed room.
#[derive(Clone, Debug)]
pub struct ContradictedLimit {
    /// The window as the runner named it.
    pub window: Option<String>,
    /// What the reading said about the window, for the caller to compare a
    /// later reading with. The store keeps it as it is.
    pub used: Option<serde_json::Value>,
}

struct ReportSelection {
    model: String,
    provider_identity_json: Option<String>,
    created_at: i64,
    ledger: bool,
    route_key: Option<String>,
    provider: Option<String>,
}

fn report_admission_owner(admission: &AccountAdmissionRow) -> String {
    serde_json::json!([
        "account_admission",
        admission.principal,
        admission.admission_id
    ])
    .to_string()
}

impl AccountTx<'_> {
    /// The selected model, recorded provider identity and launch clock of a
    /// decision, and whether they came from the decision ledger. A backup may
    /// restore the ledger empty while it keeps the v1 binding, so a missing
    /// ledger row falls back to the binding's model and creation time, which
    /// has no provider identity. `None` when neither row exists.
    fn report_decision_selection(
        &self,
        decision: &str,
    ) -> RouteStateResult<Option<ReportSelection>> {
        let ledger = self
            .conn
            .query_row(
                "SELECT d.selected_model_id,d.provider_identity_json,COALESCE(v.created_at_ms,d.created_at),
                   CASE WHEN v.provider=d.selected_provider_id AND v.model=d.selected_model_id THEN d.selected_route_key END,
                   d.selected_provider_id
                 FROM model_route_decisions d LEFT JOIN routing_v1_decision v ON v.decision_id=d.id WHERE d.id=?1",
                [decision],
                |row| Ok(ReportSelection { model: row.get(0)?, provider_identity_json: row.get(1)?,
                    created_at: row.get(2)?, ledger: true, route_key: row.get(3)?, provider: row.get(4)? }),
            )
            .optional()
            .map_err(err)?;
        if ledger.is_some() {
            return Ok(ledger);
        }
        self.conn
            .query_row(
                "SELECT model,created_at_ms FROM routing_v1_decision WHERE decision_id=?1",
                [decision],
                |row| {
                    Ok(ReportSelection {
                        model: row.get(0)?,
                        provider_identity_json: None,
                        created_at: row.get(1)?,
                        ledger: false,
                        route_key: None,
                        provider: None,
                    })
                },
            )
            .optional()
            .map_err(err)
    }

    /// Settle success using the admission's identity, `committed_at` cutoff and
    /// exact probe proof. Return the origins actually cleared for observation effects.
    pub fn heal_admission_success(
        &self,
        admission: &AccountAdmissionRow,
        size: Option<u32>,
        decision: Option<&str>,
        scope: Option<&crate::QuotaSuccessScope>,
        now: i64,
    ) -> RouteStateResult<Vec<crate::FenceRecheck>> {
        #[cfg(any(test, feature = "test-support"))]
        let _writer_entry =
            crate::writer_entry_trace::enter("account_tx::report_delivery::heal_admission_success");
        if !crate::fence_rechecks::enabled(self.conn).map_err(err)? {
            return Ok(Vec::new());
        }
        let owner = report_admission_owner(admission);
        let origins: Vec<_> = self
            .fence_rechecks()?
            .into_iter()
            .filter(|origin| {
                origin.applies(
                    &admission.provider,
                    &admission.account_id,
                    &admission.credential_id,
                    &admission.model,
                ) && origin
                    .principal
                    .as_deref()
                    .is_none_or(|p| p == admission.principal)
                    && origin
                        .admission_id
                        .as_deref()
                        .is_none_or(|id| id == admission.admission_id)
                    && origin
                        .size_class
                        .is_none_or(|class| Some(class as u32) == size)
            })
            .collect();
        // Pool-scoped fences require the success scope to cover their pool
        // and model. Whole-account fences pass the scope to the probe healer,
        // which proves only the recovery-set pools the request used.
        let mut captured = Vec::new();
        for origin in &origins {
            if origin.kind == "account" {
                let key: Vec<serde_json::Value> =
                    serde_json::from_str(&origin.origin_key).map_err(err)?;
                let blocks = self.current_blocks()?;
                // A cleared source has nothing left for this success to heal,
                // whether the command uses published state or must load it
                // from its database connection.
                let pool = match key[0].as_str().and_then(|id| blocks.account_fence(id)) {
                    Some((_, pool, _)) => pool.map(str::to_owned),
                    None => continue,
                };
                if let Some(pool) = pool {
                    let pool = serde_json::from_str(&pool).map_err(err)?;
                    if !scope.is_some_and(|scope| scope.used(&pool, &admission.model)) {
                        continue;
                    }
                }
            }
            captured.push(origin.clone());
        }
        self.heal_report_probe(
            &owner,
            decision,
            true,
            &admission.model,
            admission.committed_at,
            &captured,
            scope,
            now,
        )?;
        let serving: Vec<_> = self
            .fence_rechecks()?
            .into_iter()
            .filter(|origin| {
                origin.principal.is_none()
                    && origin.applies_to_probe_route(None)
                    && origin.evidence_at < admission.committed_at
                    && origins.iter().any(|scoped| {
                        scoped.kind == origin.kind
                            && scoped.origin_key == origin.origin_key
                            && scoped.evidence == origin.evidence
                    })
            })
            .collect();
        self.heal_origins(
            &serving,
            &admission.model,
            admission.committed_at,
            now,
            scope,
            false,
        )?;
        let remaining = self.fence_rechecks()?;
        Ok(origins
            .into_iter()
            .filter(|origin| {
                !remaining.iter().any(|other| {
                    other.kind == origin.kind
                        && other.origin_key == origin.origin_key
                        && other.evidence == origin.evidence
                })
            })
            .collect())
    }

    /// Recover ordinary route evidence only when the full ledger selection
    /// names the proved serving capacity. The caller must verify the credential.
    #[allow(clippy::too_many_arguments)]
    pub fn heal_report_selected_route(
        &self,
        route_key: Option<String>,
        selected_provider: Option<String>,
        selected_model: Option<String>,
        serving: CapacityId<&str>,
        account: &str,
        credential: &str,
        size: Option<u32>,
        admitted_at: i64,
        now: i64,
        decision: &str,
    ) -> RouteStateResult<()> {
        #[cfg(any(test, feature = "test-support"))]
        let _writer_entry = crate::writer_entry_trace::enter(
            "account_tx::report_delivery::heal_report_selected_route",
        );
        if let Some(route) = RouteIdentity::selected_for_capacity(
            route_key,
            selected_provider,
            selected_model,
            serving,
        ) {
            self.heal_report_serving_route(
                route.as_view(),
                account,
                credential,
                size,
                admitted_at,
                now,
                decision,
                None,
            )?;
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn heal_report_serving_route(
        &self,
        route: RouteId<&str>,
        account: &str,
        credential: &str,
        size: Option<u32>,
        admitted_at: i64,
        now: i64,
        decision: &str,
        admission_owner: Option<&str>,
    ) -> RouteStateResult<()> {
        let key = RouteIdentity::Typed(route).key();
        let (provider, model) = (route.capacity().provider(), route.capacity().model());
        let origins = self.fence_rechecks()?;
        let Some(origin) = origins.iter().find(|origin| {
            origin.kind == "route"
                && origin.origin_key == key
                && origin.applies(provider, account, credential, model)
                && origin.evidence_at < admitted_at
                && origin.principal.is_none()
                && origin
                    .size_class
                    .is_none_or(|class| Some(class as u32) == size)
        }) else {
            return Ok(());
        };
        let blocks = self.current_blocks()?;
        // An existing authorization, even a stale one, must go through
        // probe settlement, which checks both evidence and claim generation.
        if origin.claim_owner.is_some()
            || blocks.authorizations().any(|proof| {
                proof.kind == "route"
                    && proof.origin_key == key
                    && (proof.owner == decision
                        || admission_owner == Some(proof.owner.as_str())
                        || (proof.evidence == origin.evidence
                            && proof.evidence_at == origin.evidence_at
                            && crate::fence_rechecks::test_is_current(&blocks, proof, false)))
            })
        {
            return Ok(());
        }
        drop(blocks);
        self.heal_origins(
            std::slice::from_ref(origin),
            model,
            admitted_at,
            now,
            None,
            false,
        )
    }

    fn heal_report_run(
        &self,
        decision: &str,
        run: Option<&str>,
        effects: &V1ReportEffects,
        first: bool,
        now: i64,
    ) -> RouteStateResult<()> {
        if !crate::fence_rechecks::enabled(self.conn).map_err(err)? {
            return Ok(());
        }
        let admissions = self.admissions_for_run(decision, run)?;
        if admissions.len() > 1 {
            tracing::warn!(
                decision,
                run,
                "completed report has ambiguous admissions; no fences healed"
            );
            return Ok(());
        }
        if let Some((admission, size, route)) = admissions.into_iter().next() {
            if effects
                .reported_credential
                .as_deref()
                .is_some_and(|id| id != admission.credential_id)
            {
                tracing::warn!(
                    decision,
                    run,
                    "completed report credential differs from admission; no fences healed"
                );
                return Ok(());
            }
            if let Some(route) = &route {
                self.heal_report_serving_route(
                    route.as_view(),
                    &admission.account_id,
                    &admission.credential_id,
                    size,
                    admission.committed_at,
                    now,
                    decision,
                    Some(&report_admission_owner(&admission)),
                )?;
            }
            self.heal_admission_success(
                &admission,
                size,
                Some(decision),
                effects.quota_scope.as_ref(),
                now,
            )?;
        } else {
            // A decision without an account admission still owns its selection
            // probe. The decision clock is the conservative launch bound when
            // no admission supplies a run-specific clock.
            let Some(selection) = self.report_decision_selection(decision)? else {
                tracing::warn!(
                    decision,
                    run,
                    "completed report names an unknown decision; no fences healed"
                );
                return Ok(());
            };
            let ReportSelection {
                model,
                provider_identity_json,
                created_at: at,
                ledger,
                route_key,
                provider: selected_provider,
            } = selection;
            if self.probe_report_matches(decision, effects.reported_credential.as_deref(), false)? {
                let authorized = !self
                    .current_blocks()?
                    .authorizations_of(decision)
                    .is_empty();
                self.heal_report_probe(
                    decision,
                    None,
                    false,
                    &model,
                    at,
                    &self.fence_rechecks()?,
                    effects.quota_scope.as_ref(),
                    now,
                )?;
                // Only the first report may heal older matching serving evidence
                // without a probe authorization. If this decision held one (a
                // `fence_probe_authorization` row it owns), only
                // `heal_report_probe` above may settle it. That requires the row's
                // evidence (the refusal that started the block) and its claim
                // generation (which numbered test request this was) to still match
                // the block's recheck row, with the claim made no later than the
                // decision's creation. Ordinary serving recovery must not bypass
                // those checks.
                if authorized || !first {
                    return Ok(());
                }
                // Without the ledger row (a backup may restore the ledger
                // empty) the selected credential's identity is unknown, so
                // there is nothing to check the lifted credential against.
                if !ledger {
                    tracing::warn!(
                        decision,
                        run,
                        "decision ledger row is missing; serving fences not lifted"
                    );
                    return Ok(());
                }
                let identity = provider_identity_json.and_then(|raw| {
                    serde_json::from_str::<striatum_core::route_state_store::ProviderOutcome>(&raw)
                        .ok()
                });
                if let Some((provider, credential)) = &effects.lift_credential {
                    if identity
                        .as_ref()
                        .and_then(|identity| identity.credential_id.as_deref())
                        .is_none_or(|id| id == credential)
                    {
                        let account = identity.as_ref().map_or(credential.as_str(), |identity| {
                            identity.account_ref.as_str()
                        });
                        self.heal_report_selected_route(
                            route_key,
                            selected_provider,
                            Some(model.clone()),
                            CapacityId::from_parts(provider.as_str(), model.as_str()),
                            account,
                            credential,
                            None,
                            at,
                            now,
                            decision,
                        )?;
                        self.heal_serving_fences_in_scope(
                            provider,
                            account,
                            credential,
                            &model,
                            None,
                            at,
                            now,
                            effects.quota_scope.as_ref(),
                        )?;
                    }
                }
            }
        }
        Ok(())
    }

    pub fn record_non_quota_size_refusal(
        &self,
        fact: &AccountSizeRefusal,
        now: i64,
    ) -> RouteStateResult<()> {
        #[cfg(any(test, feature = "test-support"))]
        let _writer_entry = crate::writer_entry_trace::enter(
            "account_tx::report_delivery::record_non_quota_size_refusal",
        );
        let mut capped = fact.clone();
        capped.expires_at = capped.expires_at.min(now.saturating_add(3_600_000));
        let row = crate::block_storage::size_source(&capped, false).map_err(err)?;
        let blocks = self.current_blocks()?;
        blocks
            .check_source(
                self.conn,
                "non_quota_size",
                &row.block.origin_key,
                &fact.provider,
            )
            .map_err(err)?;
        let newer = blocks
            .source_record("non_quota_size", &row.block.origin_key)
            .is_none_or(|prior| prior.origin().evidence_at <= fact.observed_at);
        drop(blocks);
        if newer {
            crate::block_storage::write_source(self.conn, &row).map_err(err)?;
        }
        crate::fence_rechecks::register_on(self, "non_quota_size", &row.block.origin_key)
            .map_err(err)
    }
    /// `contradicted` is the limit that the provider named although the last
    /// reading showed room in it.
    pub fn record_non_quota_route_fence(
        &self,
        fence: &AccountRouteFence,
        contradicted: Option<&ContradictedLimit>,
    ) -> RouteStateResult<()> {
        #[cfg(any(test, feature = "test-support"))]
        let _writer_entry = crate::writer_entry_trace::enter(
            "account_tx::report_delivery::record_non_quota_route_fence",
        );
        self.record_account_route_backoff_with_limit(fence, "billing", contradicted)
    }
    pub(crate) fn record_account_route_backoff(
        &self,
        fence: &AccountRouteFence,
        kind: &str,
    ) -> RouteStateResult<()> {
        self.record_account_route_backoff_with_limit(fence, kind, None)
    }

    fn record_account_route_backoff_with_limit(
        &self,
        fence: &AccountRouteFence,
        kind: &str,
        contradicted: Option<&ContradictedLimit>,
    ) -> RouteStateResult<()> {
        let origin = if kind == "transient" {
            "transient_route"
        } else {
            "non_quota_route"
        };
        let key = serde_json::json!([fence.provider, fence.credential_id, fence.model]).to_string();
        let blocks = self.current_blocks()?;
        blocks
            .check_source(self.conn, origin, &key, &fence.provider)
            .map_err(err)?;
        let mut merged = fence.clone();
        merged.until_ms = merged
            .until_ms
            .min(fence.recorded_at.saturating_add(3_600_000));
        if let Some((prior, last)) =
            blocks.non_quota_route_fence(&fence.provider, &fence.credential_id, &fence.model, kind)
        {
            // Keep the newer deadline and any probe claim against that evidence.
            if fence.recorded_at < last {
                return Ok(());
            }
            merged.recorded_at = prior.recorded_at;
        }
        let mut row = crate::block_storage::account_route_source(
            &merged,
            origin,
            kind,
            Some(fence.recorded_at),
        )
        .map_err(err)?;
        if let Some(limit) =
            contradicted.filter(|limit| limit.window.is_some() || limit.used.is_some())
        {
            // The route decoder reads the typed columns, not this evidence
            // array. Keep its earlier entries in place for older readers.
            let mut evidence =
                serde_json::json!([merged.until_ms, fence.recorded_at, limit.window]);
            if let (Some(used), Some(evidence)) = (&limit.used, evidence.as_array_mut()) {
                evidence.push(used.clone());
            }
            row.block.evidence = evidence.to_string();
        }
        drop(blocks);
        crate::block_storage::write_source(self.conn, &row).map_err(err)?;
        self.conn
            .execute(
                "UPDATE block SET claim_owner=NULL WHERE kind=?1 AND origin_key=?2",
                params![origin, key],
            )
            .map_err(err)?;
        crate::fence_rechecks::register_on(self, origin, &row.block.origin_key).map_err(err)
    }
    /// Record a credential refusal in the same transaction as its observation.
    pub fn record_credential_refusal(
        &self,
        refusal: &CredentialRefusal,
        fingerprint: Option<&str>,
        console_credit_micros_at_refusal: Option<i64>,
        now: i64,
    ) -> RouteStateResult<()> {
        #[cfg(any(test, feature = "test-support"))]
        let _writer_entry = crate::writer_entry_trace::enter(
            "account_tx::report_delivery::record_credential_refusal",
        );
        let effects = V1ReportEffects {
            credential_refusal: Some((refusal.clone(), fingerprint.map(str::to_owned))),
            console_credit_micros_at_refusal,
            ..Default::default()
        };
        apply_account_effects(self, &effects, now).map_err(err)
    }

    pub fn clear_credential_entitlement_fence(
        &self,
        provider: &str,
        credential: &str,
    ) -> RouteStateResult<()> {
        #[cfg(any(test, feature = "test-support"))]
        let _writer_entry = crate::writer_entry_trace::enter(
            "account_tx::report_delivery::clear_credential_entitlement_fence",
        );
        crate::block_storage::remove_source(
            self.conn,
            "credential",
            &serde_json::json!([provider, credential]).to_string(),
            crate::now_ms(),
            "credential cleared",
        )
        .map(|_| ())
        .map_err(err)
    }

    /// Delete a credential refusal that a decision read as `fence`: keyed and
    /// naming every column, so it fails with [`crate::block_state::diverged`]
    /// if SQL holds another refusal for the credential.
    pub fn clear_held_entitlement_fence(
        &self,
        fence: &striatum_core::route_state_store::CredentialEntitlementFence,
    ) -> RouteStateResult<()> {
        #[cfg(any(test, feature = "test-support"))]
        let _writer_entry = crate::writer_entry_trace::enter(
            "account_tx::report_delivery::clear_held_entitlement_fence",
        );
        self.clear_held_entitlement_fence_at(fence, crate::now_ms())
    }

    /// Keep a successful report's captured time on the retained refusal row;
    /// statement execution can occur later or repeat after a writer retry.
    pub(crate) fn clear_held_entitlement_fence_at(
        &self,
        fence: &striatum_core::route_state_store::CredentialEntitlementFence,
        now: i64,
    ) -> RouteStateResult<()> {
        let changed = self.conn.execute("UPDATE block SET source_present=0,cleared_at=?6,cleared_by='removed',claim_owner=NULL
            WHERE kind='credential' AND is_origin=1 AND source_present=1 AND provider=?1 AND credential_id=?2
            AND code=?3 AND listing_fingerprint IS ?4 AND observed_at=?5",
            params![fence.provider_id,fence.credential_id,fence.code,fence.listing_fingerprint,fence.observed_at_ms,now]).map_err(err)?;
        crate::block_state::expect_changes(
            changed,
            1,
            format_args!(
                "clear of credential refusal {} {}",
                fence.provider_id, fence.credential_id
            ),
        )
        .map_err(err)
    }

    pub fn report_credential_refusals(
        &self,
    ) -> RouteStateResult<Vec<striatum_core::route_state_store::CredentialEntitlementFence>> {
        #[cfg(any(test, feature = "test-support"))]
        let _writer_entry = crate::writer_entry_trace::enter(
            "account_tx::report_delivery::report_credential_refusals",
        );
        Ok(self.current_blocks()?.entitlement_fences())
    }

    pub fn report_route_fences(&self, _now: i64) -> RouteStateResult<Vec<AccountRouteFence>> {
        #[cfg(any(test, feature = "test-support"))]
        let _writer_entry =
            crate::writer_entry_trace::enter("account_tx::report_delivery::report_route_fences");
        Ok(self.current_blocks()?.route_fences("quota"))
    }
}

#[cfg(test)]
fn report_crash(point: &str) {
    if std::env::var("ROUTING_REPORT_CRASH").ok().as_deref() == Some(point) {
        std::process::exit(86);
    }
}

fn sql_error(error: RouteStateStoreError) -> rusqlite::Error {
    rusqlite::Error::ToSqlConversionFailure(Box::new(error))
}

fn apply_account_effects(
    tx: &AccountTx<'_>,
    effects: &V1ReportEffects,
    now: i64,
) -> rusqlite::Result<()> {
    if let Some((route, capacity, update)) = &effects.route_state {
        tx.update_route_state(route, capacity, update)
            .map_err(sql_error)?;
    }
    let conn = tx.conn;
    if let Some(fence) = &effects.non_quota_route_fence {
        tx.record_non_quota_route_fence(fence, None)
            .map_err(sql_error)?;
    }
    if let Some(fence) = &effects.route_fence {
        tx.record_account_route_fence(fence).map_err(sql_error)?;
    }
    if let Some(fact) = &effects.eligibility {
        tx.record_eligibility(fact).map_err(sql_error)?;
    }
    if let Some((refusal, fingerprint)) = &effects.credential_refusal {
        let state = tx.current_blocks().map_err(crate::storage_fault::carried)?;
        state.check_source(
            conn,
            "credential",
            &serde_json::json!([refusal.provider_id, refusal.credential_id]).to_string(),
            &refusal.provider_id,
        )?;
        let prior = state.entitlement_fence(&refusal.provider_id, &refusal.credential_id);
        let same_evidence = prior
            .as_ref()
            .is_some_and(|prior| prior.code == refusal.code && prior.observed_at_ms >= now);
        let changed = if refusal.code == "signed_out"
            && prior.as_ref().is_some_and(|row| row.code != "signed_out")
        {
            0
        } else {
            let listing_fingerprint = match &prior {
                Some(row) if row.code == "signed_out" && refusal.code != "signed_out" => {
                    fingerprint.clone()
                }
                Some(row) => row
                    .listing_fingerprint
                    .clone()
                    .or_else(|| fingerprint.clone()),
                None => fingerprint.clone(),
            };
            let fence = striatum_core::route_state_store::CredentialEntitlementFence {
                provider_id: refusal.provider_id.clone(),
                credential_id: refusal.credential_id.clone(),
                code: refusal.code.clone(),
                listing_fingerprint,
                observed_at_ms: prior
                    .as_ref()
                    .map_or(now, |row| row.observed_at_ms.max(now)),
                console_credit_micros_at_refusal: if same_evidence {
                    prior
                        .as_ref()
                        .and_then(|row| row.console_credit_micros_at_refusal)
                } else {
                    effects.console_credit_micros_at_refusal
                },
            };
            crate::block_storage::write_source(
                conn,
                &crate::block_storage::credential_source(&fence)?,
            )?
        };
        // A sign-in report must not replace or postpone an independent refusal.
        if changed != 0 && crate::fence_rechecks::enabled(conn)? {
            // A matched SQLite upsert is not necessarily new evidence. Keep a
            // prior interpretation and claim when the code and retained receipt
            // time are identical, even if quota readings changed in between.
            if !same_evidence {
                conn.execute("UPDATE block SET claim_owner=NULL,classified=0 WHERE kind='credential' AND is_origin=1 AND source_present=1 AND provider=?1 AND credential_id=?2",params![refusal.provider_id,refusal.credential_id])?;
            }
            crate::fence_rechecks::register_on(
                tx,
                "credential",
                &serde_json::json!([refusal.provider_id, refusal.credential_id]).to_string(),
            )?;
        }
    }
    if let Some(fact) = &effects.size_refusal {
        tx.record_account_size_refusal(fact).map_err(sql_error)?;
    }
    if let Some(fact) = &effects.non_quota_size_refusal {
        tx.record_non_quota_size_refusal(fact, now)
            .map_err(sql_error)?;
    }
    Ok(())
}

/// Everything in the row comes from the report and the decision's binding, not
/// from the ledger, whose row may have been pruned by then.
/// The legacy `duration_ms` and `workload_class` columns remain on disk but are unused.
fn insert_usage(conn: &Connection, usage: &V1ReportUsage) -> rusqlite::Result<bool> {
    let obs = &usage.observation;
    let (task_id, workload) = usage
        .task
        .as_ref()
        .map(|task| (task.task_id.as_str(), task.workload.as_str()))
        .unzip();
    let price_status = if usage.tier_served.is_some() && usage.cost.is_none() {
        Some("served_unpriced")
    } else if usage.tier_served.is_some() && usage.cost_is_certain {
        Some("confirmed")
    } else if usage.tier_served.is_some() || usage.tier_applied.is_some() {
        Some("unconfirmed_estimate")
    } else {
        None
    };
    let inserted = conn.execute(
        "INSERT INTO model_route_usage (id,task_id,route_key,capacity_key,provider_id,input_tokens,output_tokens,
         observed_at,reasoning_tokens,cached_read_tokens,cache_write_tokens,account_key,task_workload,
         service_tier_applied,service_tier_served,service_tier_price_status,service_tier_cost_usd)
         VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17)
         ON CONFLICT(id) DO NOTHING",
        params![
            obs.id, task_id, obs.route_key, obs.capacity_key, obs.provider_id,
            obs.input_tokens.and_then(stored_token_count), stored_output_tokens(obs.output_tokens),
            floored_i64(obs.observed_at), obs.reasoning_tokens.and_then(stored_token_count),
            obs.cached_read_tokens.and_then(stored_token_count), obs.cache_write_tokens.and_then(stored_token_count),
            obs.account_key, workload, usage.tier_applied, usage.tier_served, price_status, usage.cost
        ],
    )?;
    Ok(inserted == 1)
}

fn report_outcome(
    conn: &Connection,
    decision_id: &str,
    outcome: RouteOutcome,
    error: Option<&str>,
    now: i64,
) -> rusqlite::Result<()> {
    // Reports preserve the run audit without creating model-health or quota
    // evidence. The first-report claim updates affinity separately.
    conn.execute(
        "UPDATE model_route_decisions SET outcome=?2,outcome_at=?3,outcome_error=?4 WHERE id=?1",
        params![decision_id, outcome.as_str(), now, error],
    )
    .map(|_| ())
}

/// The provider and model a decision selected. The ledger row is preferred;
/// when a backup restored the ledger empty, the v1 binding still names both.
fn decision_route(
    conn: &Connection,
    decision_id: &str,
) -> rusqlite::Result<(Option<String>, Option<String>)> {
    let ledger = conn
        .query_row(
            "SELECT selected_provider_id,selected_model_id FROM model_route_decisions WHERE id=?1",
            [decision_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    if let Some(route) = ledger {
        return Ok(route);
    }
    Ok(conn
        .query_row(
            "SELECT provider,model FROM routing_v1_decision WHERE decision_id=?1",
            [decision_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?
        .unwrap_or((None, None)))
}

#[cfg(test)]
mod tests;
