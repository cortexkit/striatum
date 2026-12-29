use super::*;
use crate::{V1Recorded, COST_RESTRICTION_MEMBER};
use run_evidence::BILLING_MARKER_MEMBER;

pub enum ContinuationRecord<'a> {
    Plain(&'a V1Recorded),
    /// The caller has validated the refusal before recording the answer.
    Billing {
        record: &'a V1Recorded,
        marker: &'a BillingContinuationMarker,
    },
}

impl<'a> From<&'a V1Recorded> for ContinuationRecord<'a> {
    fn from(record: &'a V1Recorded) -> Self {
        Self::Plain(record)
    }
}

impl AccountTx<'_> {
    /// Sign-in exclusions belong to the run, not to the global fence's clock.
    pub fn signed_out_credentials(
        &self,
        principal: &str,
        admission: &str,
        run: &str,
    ) -> RouteStateResult<Vec<String>> {
        #[cfg(any(test, feature = "test-support"))]
        let _writer_entry = crate::writer_entry_trace::enter(
            "account_tx::account_selection::continuation::signed_out_credentials",
        );
        let mut statement = self
            .conn
            .prepare(
                "SELECT DISTINCT json_extract(body_json,'$.exhausted.credential_id')
             FROM (SELECT observation_json AS body_json FROM account_observation
               WHERE principal=?1 AND admission_id=?2 AND bound=1 AND kind='signed_out')
             WHERE json_extract(body_json,'$.run_id')=?3",
            )
            .map_err(err)?;
        let rows = statement
            .query_map(params![principal, admission, run], |row| row.get(0))
            .map_err(err)?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(err)?;
        Ok(rows)
    }

    /// Remember an unusable vault state so a later usable listing lifts sign-in
    /// evidence even when the original active listing had the same record version.
    pub fn update_signed_out_fingerprint(
        &self,
        fence: &striatum_core::route_state_store::CredentialEntitlementFence,
        fingerprint: &str,
    ) -> RouteStateResult<()> {
        #[cfg(any(test, feature = "test-support"))]
        let _writer_entry = crate::writer_entry_trace::enter(
            "account_tx::account_selection::continuation::update_signed_out_fingerprint",
        );
        if fence.code == striatum_core::route_state_store::SIGNED_OUT_FENCE_CODE {
            self.update_credential_fingerprint(fence, fingerprint)?;
        }
        Ok(())
    }

    pub fn has_expired_continuations(&self, now: i64) -> RouteStateResult<bool> {
        #[cfg(any(test, feature = "test-support"))]
        let _writer_entry = crate::writer_entry_trace::enter(
            "account_tx::account_selection::continuation::has_expired_continuations",
        );
        let exists=self.conn.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='account_continue')", [], |row|row.get::<_,bool>(0)).map_err(err)?;
        if !exists {
            return Ok(false);
        }
        self.conn.query_row("SELECT EXISTS(SELECT 1 FROM account_continue WHERE used_at_ms IS NULL AND released_at_ms IS NULL AND valid_until_ms<=?1)",params![now],|row|row.get(0)).map_err(err)
    }

    pub fn continuation(
        &self,
        principal: &str,
        selection: &str,
    ) -> RouteStateResult<Option<V1Recorded>> {
        #[cfg(any(test, feature = "test-support"))]
        let _writer_entry = crate::writer_entry_trace::enter(
            "account_tx::account_selection::continuation::continuation",
        );
        self.conn.query_row(
            "SELECT request_json, answer_json FROM account_continue WHERE principal=?1 AND selection_id=?2",
            params![principal, selection],
            |row| Ok(V1Recorded { body_json: row.get(0)?, answer_json: row.get(1)? }),
        ).optional().map_err(err)
    }

    /// The offer's reservation belongs to the original admission and run, not a new run.
    pub fn continued_reservation(
        &self,
        principal: &str,
        admission: &str,
        run: &str,
        decision: &str,
    ) -> RouteStateResult<Option<String>> {
        #[cfg(any(test, feature = "test-support"))]
        let _writer_entry = crate::writer_entry_trace::enter(
            "account_tx::account_selection::continuation::continued_reservation",
        );
        self.conn.query_row(
            "SELECT reservation_id FROM account_continue WHERE principal=?1 AND admission_id=?2 AND run_id=?3 AND decision_id=?4 AND released_at_ms IS NULL",
            params![principal, admission, run, decision], |row| row.get(0),
        ).optional().map_err(err)
    }

    pub fn continuation_has_used_successor(
        &self,
        principal: &str,
        admission: &str,
        run: &str,
        decision: &str,
    ) -> RouteStateResult<bool> {
        #[cfg(any(test, feature = "test-support"))]
        let _writer_entry = crate::writer_entry_trace::enter(
            "account_tx::account_selection::continuation::continuation_has_used_successor",
        );
        self.conn.query_row("SELECT EXISTS(SELECT 1 FROM account_continue WHERE principal=?1 AND admission_id=?2 AND run_id=?3 AND previous_decision_id=?4 AND used_at_ms IS NOT NULL)",
            params![principal,admission,run,decision],|row|row.get(0)).map_err(err)
    }

    /// Returns the validated exhausted account for a recorded billing marker.
    #[allow(clippy::too_many_arguments)]
    pub fn record_continuation<'a>(
        &self,
        principal: &str,
        selection: &str,
        record: impl Into<ContinuationRecord<'a>>,
        run: &str,
        admission: &str,
        previous: &str,
        offer: Option<(&str, &str, i64)>,
    ) -> RouteStateResult<Option<String>> {
        #[cfg(any(test, feature = "test-support"))]
        let _writer_entry = crate::writer_entry_trace::enter(
            "account_tx::account_selection::continuation::record_continuation",
        );
        let (record, marker) = match record.into() {
            ContinuationRecord::Plain(record) => (record, None),
            ContinuationRecord::Billing { record, marker } => (record, Some(marker)),
        };
        let question = serde_json::from_str::<serde_json::Value>(&record.body_json);
        if question
            .as_ref()
            .is_ok_and(|body| body.get(BILLING_MARKER_MEMBER).is_some())
        {
            return Err(err(
                "billing evidence must be supplied by the continuation writer",
            ));
        }
        let marked;
        let (request_json, exhausted_account) = if let Some(marker) = marker {
            let mut question = question.map_err(err)?;
            let account = marker
                .question_account(&question, run, admission)
                .ok_or_else(|| {
                    err("billing evidence does not match the stored continuation question")
                })?
                .to_owned();
            // Add evidence to the composed question so existing replay metadata stays intact.
            question[BILLING_MARKER_MEMBER] = serde_json::to_value(marker).map_err(err)?;
            marked = serde_json::to_string(&question).map_err(err)?;
            (&marked, Some(account))
        } else {
            (&record.body_json, None)
        };
        self.conn.execute(
            "INSERT INTO account_continue (principal,selection_id,request_json,answer_json,run_id,admission_id,previous_decision_id,decision_id,reservation_id,valid_until_ms) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)",
            params![principal,selection,request_json,record.answer_json,run,admission,previous,
                offer.map(|o|o.0),offer.map(|o|o.1),offer.map(|o|o.2)],
        ).map(|_|exhausted_account).map_err(err)
    }

    /// Unused offers stop consuming admission demand at the deadline, even if never retried.
    pub fn release_expired_continuations(&self, now: i64) -> RouteStateResult<()> {
        #[cfg(any(test, feature = "test-support"))]
        let _writer_entry = crate::writer_entry_trace::enter(
            "account_tx::account_selection::continuation::release_expired_continuations",
        );
        if !self.conn.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='account_continue')", [], |row|row.get::<_,bool>(0)).map_err(err)? {
            return Ok(());
        }
        // Each release is recorded at the offer's own deadline, not when a
        // command noticed it lapsed, so every releaser (a reader's view of
        // the state, any command, the Tick) records the same time. A
        // reservation named by several lapsed offers takes the first offer's.
        self.conn.execute(
            "UPDATE account_admission SET state='released', released_at=(SELECT c.valid_until_ms FROM account_continue c WHERE c.principal=account_admission.principal AND c.reservation_id=account_admission.admission_id AND c.used_at_ms IS NULL AND c.released_at_ms IS NULL AND c.valid_until_ms<=?1 ORDER BY c.rowid LIMIT 1) WHERE state='reserved' AND (principal,admission_id) IN (SELECT principal,reservation_id FROM account_continue WHERE used_at_ms IS NULL AND released_at_ms IS NULL AND valid_until_ms<=?1)", params![now],
        ).map_err(err)?;
        self.conn.execute(
            "UPDATE account_continue SET released_at_ms=valid_until_ms WHERE used_at_ms IS NULL AND released_at_ms IS NULL AND valid_until_ms<=?1", params![now],
        ).map(|_|()).map_err(err)
    }

    pub fn use_continuation(&self, decision: &str, now: i64) -> RouteStateResult<()> {
        #[cfg(any(test, feature = "test-support"))]
        let _writer_entry = crate::writer_entry_trace::enter(
            "account_tx::account_selection::continuation::use_continuation",
        );
        self.release_expired_continuations(now)?;
        self.conn.execute(
            "UPDATE account_admission SET state='started', started_at=?2, last_observed_at=MAX(COALESCE(last_observed_at, ?2), ?2), run_id=(SELECT run_id FROM account_continue WHERE decision_id=?1) WHERE state='reserved' AND (principal,admission_id) IN (SELECT principal,reservation_id FROM account_continue WHERE decision_id=?1 AND used_at_ms IS NULL AND released_at_ms IS NULL)", params![decision,now],
        ).map_err(err)?;
        self.conn.execute(
            "UPDATE account_continue SET used_at_ms=?2 WHERE decision_id=?1 AND used_at_ms IS NULL AND released_at_ms IS NULL", params![decision,now],
        ).map_err(err)?;
        // Once a successor serves, competing offers from its predecessor cannot serve.
        let siblings: Vec<(String, String)> = self.conn.prepare(
            "SELECT c.principal,c.reservation_id FROM account_continue c JOIN account_continue used
             ON c.principal=used.principal AND c.admission_id=used.admission_id AND c.run_id=used.run_id
             AND c.previous_decision_id=used.previous_decision_id
             WHERE used.decision_id=?1 AND used.used_at_ms IS NOT NULL
             AND c.used_at_ms IS NULL AND c.released_at_ms IS NULL AND c.reservation_id IS NOT NULL",
        ).map_err(err)?.query_map([decision], |row| Ok((row.get(0)?,row.get(1)?)))
            .map_err(err)?.collect::<rusqlite::Result<_>>().map_err(err)?;
        for (principal, reservation) in siblings {
            self.release_continued_reservation(&principal, &reservation, now)?;
        }
        Ok(())
    }

    /// Observations keep the original admission identity even after the account moves.
    #[allow(clippy::too_many_arguments)]
    pub fn use_observed_continuation(
        &self,
        principal: &str,
        admission: &str,
        run: &str,
        account: &str,
        credential: Option<&str>,
        now: i64,
    ) -> RouteStateResult<bool> {
        #[cfg(any(test, feature = "test-support"))]
        let _writer_entry = crate::writer_entry_trace::enter(
            "account_tx::account_selection::continuation::use_observed_continuation",
        );
        let decision: Option<String> = self.conn.query_row(
            "SELECT c.decision_id FROM account_continue c
             JOIN account_admission original ON original.principal=c.principal AND original.admission_id=c.admission_id
             JOIN account_admission reservation ON reservation.principal=c.principal AND reservation.admission_id=c.reservation_id
             WHERE c.principal=?1 AND c.admission_id=?2 AND c.run_id=?3
             AND original.state='started' AND original.run_id=?3
             AND reservation.account_id=?4 AND (?5 IS NULL OR reservation.credential_id=?5)
             AND c.used_at_ms IS NULL AND c.released_at_ms IS NULL AND c.valid_until_ms>?6
             AND NOT EXISTS(SELECT 1 FROM account_continue successor
                 WHERE successor.principal=c.principal AND successor.admission_id=c.admission_id
                 AND successor.run_id=c.run_id AND successor.previous_decision_id=c.previous_decision_id
                 AND successor.used_at_ms IS NOT NULL)
             ORDER BY c.rowid DESC LIMIT 1",
            params![principal,admission,run,account,credential,now], |row| row.get(0),
        ).optional().map_err(err)?;
        let Some(decision) = decision else {
            return Ok(false);
        };
        self.use_continuation(&decision, now)?;
        Ok(true)
    }

    pub fn latest_used_continuation(
        &self,
        principal: &str,
        admission: &str,
    ) -> RouteStateResult<Option<AccountAdmissionRow>> {
        #[cfg(any(test, feature = "test-support"))]
        let _writer_entry = crate::writer_entry_trace::enter(
            "account_tx::account_selection::continuation::latest_used_continuation",
        );
        let reservation: Option<String> = self
            .conn
            .query_row(
                "SELECT reservation_id FROM account_continue WHERE principal=?1 AND admission_id=?2
             AND used_at_ms IS NOT NULL ORDER BY rowid DESC LIMIT 1",
                params![principal, admission],
                |row| row.get(0),
            )
            .optional()
            .map_err(err)?;
        reservation
            .map(|id| self.admission(principal, &id))
            .transpose()
            .map(Option::flatten)
    }

    fn release_continued_reservation(
        &self,
        principal: &str,
        reservation: &str,
        now: i64,
    ) -> RouteStateResult<()> {
        if let Some(row) = self.admission(principal, reservation)? {
            self.mark_admission_released(principal, reservation, now)?;
            // Sibling reservations can share a pin with the successor that started.
            let serving: bool = self.conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM account_admission WHERE pin_id=?1 AND state='started')",
                [&row.pin_id], |row| row.get(0),
            ).map_err(err)?;
            if !serving {
                self.end_lease(&row.pin_id, now)?;
            }
        }
        self.conn.execute(
            "UPDATE account_continue SET released_at_ms=?3 WHERE principal=?1 AND reservation_id=?2
             AND used_at_ms IS NULL AND released_at_ms IS NULL",
            params![principal,reservation,now],
        ).map(|_|()).map_err(err)
    }

    /// The original admission owns every reservation accumulated by the run.
    /// When a run's finish also closes one of its earlier steps, only
    /// reservations whose rows were inserted before `before_rowid` (the
    /// finishing admission's row) are settled.
    pub fn finish_continuations(
        &self,
        principal: &str,
        admission: &str,
        run: &str,
        now: i64,
        before_rowid: Option<i64>,
    ) -> RouteStateResult<()> {
        #[cfg(any(test, feature = "test-support"))]
        let _writer_entry = crate::writer_entry_trace::enter(
            "account_tx::account_selection::continuation::finish_continuations",
        );
        let reservations: Vec<(String, bool)> = self
            .conn
            .prepare(
                "SELECT reservation_id,used_at_ms IS NOT NULL FROM account_continue c
             WHERE principal=?1 AND admission_id=?2 AND run_id=?3 AND reservation_id IS NOT NULL
               AND (?4 IS NULL OR (SELECT a.rowid FROM account_admission a
                    WHERE a.principal=c.principal AND a.admission_id=c.reservation_id) < ?4)",
            )
            .map_err(err)?
            .query_map(params![principal, admission, run, before_rowid], |row| {
                Ok((row.get(0)?, row.get(1)?))
            })
            .map_err(err)?
            .collect::<rusqlite::Result<_>>()
            .map_err(err)?;
        for (reservation, used) in reservations {
            if used {
                if let Some(row) = self.admission(principal, &reservation)? {
                    self.mark_admission_finished(principal, &reservation, now)?;
                    self.end_lease(&row.pin_id, now)?;
                }
            } else {
                self.release_continued_reservation(principal, &reservation, now)?;
            }
        }
        Ok(())
    }

    /// Keep an account-only offer under the run's original admission, not its reservation.
    pub fn bind_continued_account_decision(
        &self,
        decision: &str,
        admission: &str,
    ) -> RouteStateResult<()> {
        #[cfg(any(test, feature = "test-support"))]
        let _writer_entry = crate::writer_entry_trace::enter(
            "account_tx::account_selection::continuation::bind_continued_account_decision",
        );
        self.conn
            .execute(
                "UPDATE account_decision SET admission_id=?2 WHERE decision_id=?1",
                params![decision, admission],
            )
            .map(|_| ())
            .map_err(err)
    }

    /// Copy a selection's binding with what later requests act on, and its
    /// ledger row while there is one. An older binding has no facts of its own,
    /// so the copy keeps the supplied facts. The continuing admission may add a
    /// cost restriction even when the previous model decision had none.
    pub fn link_continued_decision(
        &self,
        previous: &str,
        decision: &str,
        now: i64,
        until: i64,
        facts: &crate::DecisionFacts,
    ) -> RouteStateResult<()> {
        #[cfg(any(test, feature = "test-support"))]
        let _writer_entry = crate::writer_entry_trace::enter(
            "account_tx::account_selection::continuation::link_continued_decision",
        );
        let restriction = facts.cost_restriction.map(crate::CostRestriction::as_str);
        // Copy every selection column so later pricing/profile additions follow switches too.
        let columns: Vec<String> = self
            .conn
            .prepare("PRAGMA table_info(model_route_decisions)")
            .map_err(err)?
            .query_map([], |row| row.get::<_, String>(1))
            .map_err(err)?
            .collect::<rusqlite::Result<_>>()
            .map_err(err)?;
        let values: Vec<String> = columns
            .iter()
            .map(|column| match column.as_str() {
                "id" => "?2".into(),
                "created_at" => "?3".into(),
                "previous_decision_id" => "?1".into(),
                "requirements_json" => continued_restriction_sql("requirements_json", "?4"),
                "outcome" | "outcome_at" | "outcome_error" | "provider_identity_json" => {
                    "NULL".into()
                }
                _ => format!("\"{column}\""),
            })
            .collect();
        let names = columns
            .iter()
            .map(|column| format!("\"{column}\""))
            .collect::<Vec<_>>()
            .join(",");
        // The row is history. When it was pruned, the move goes on without one.
        self.conn.execute(&format!("INSERT INTO model_route_decisions ({names}) SELECT {} FROM model_route_decisions WHERE id=?1",values.join(",")),params![previous,decision,now,restriction]).map_err(err)?;
        let binding_facts = continued_restriction_sql("COALESCE(facts_json,?5)", "?6");
        self.conn.execute(
            &format!("INSERT INTO routing_v1_decision (decision_id,principal,consumer,project_id,provider,model,variant,runner_module,affinity,created_at_ms,expires_at_ms,allowed_account_class,facts_json) SELECT ?2,principal,consumer,project_id,provider,model,variant,runner_module,affinity,?3,?4,allowed_account_class,{binding_facts} FROM routing_v1_decision WHERE decision_id=?1"),
            params![previous,decision,now,until,serde_json::to_string(facts).map_err(err)?,restriction],
        ).map(|_|()).map_err(err)
    }
}

fn continued_restriction_sql(stored: &str, restriction: &str) -> String {
    let path = format!("$.{COST_RESTRICTION_MEMBER}");
    // Keep an ordinary copy byte for byte. When adding a restriction, fail the
    // insert on malformed stored facts instead of replacing them with valid ones.
    format!(
        "CASE WHEN {restriction} IS NULL THEN {stored}
              WHEN json_type({stored}) = 'object' AND json_type({stored}, '{path}') IS NULL
                THEN json_insert({stored}, '{path}', {restriction})
              WHEN json_type({stored}, '{path}') = 'text'
                AND json_extract({stored}, '{path}') = {restriction} THEN {stored}
              ELSE json('') END"
    )
}
