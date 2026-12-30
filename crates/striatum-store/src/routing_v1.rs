//! Persistence for the routing/v1 role (migration 62): the binding of each v1
//! decision to the principal and consumer that selected it, the affinity
//! preference per `(principal, consumer, affinity)`, and the first body and
//! answer of every report and v1 admission, which make those ops idempotent.
//!
//! The ledger row `route.select` also writes is history. What later requests
//! act on is kept with the binding, see `decision_facts.rs`.

use rusqlite::{params, Connection, OptionalExtension, Row};
use striatum_core::route_state_store::ProviderOutcome;
use striatum_core::{accounts::AllowedAccountClass, DecisionInput, RouteStateResult};

use super::decision_ledger::LedgerRow;
use super::{err, DecisionFacts, SqliteRouteStateStore};

/// A failure report ends the affinity that still names its decision. The
/// partial index `routing_v1_affinity_by_decision` finds those rows by key;
/// the table's primary key leads with the affinity, not the decision.
pub(crate) const END_DECISION_AFFINITY_SQL: &str =
    "UPDATE routing_v1_affinity SET ended_at_ms=?2 WHERE decision_id=?1 AND ended_at_ms IS NULL";

const PANEL_READ_SQL: &str =
    "SELECT state_json FROM routing_v1_panel WHERE panel_id=?1 AND principal=?2";
const AFFINITY_READ_SQL: &str = "SELECT decision_id FROM routing_v1_affinity
    WHERE principal=?1 AND consumer=?2 AND affinity=?3 AND ended_at_ms IS NULL";
const ADMISSION_READ_SQL: &str = "SELECT body_json, answer_json FROM routing_v1_admission
    WHERE principal=?1 AND admission_id=?2";

fn read_admission(
    c: &Connection,
    principal: &str,
    admission_id: &str,
) -> rusqlite::Result<Option<V1Recorded>> {
    c.query_row(
        ADMISSION_READ_SQL,
        params![principal, admission_id],
        |row| {
            Ok(V1Recorded {
                body_json: row.get(0)?,
                answer_json: row.get(1)?,
            })
        },
    )
    .optional()
}
fn admission_replay_sql() -> String {
    let proof = super::account_selection::admission_cost_proof_sql("a.pin_id", "a.decision_id");
    format!(
        "SELECT v.body_json, v.answer_json, a.pin_id, {proof}
         FROM routing_v1_admission v
         LEFT JOIN account_admission a ON a.principal=?3 AND a.admission_id=?4 {keyed}
         WHERE v.principal=?1 AND v.admission_id=?2",
        keyed = super::KEYED_EXCEPTION
    )
}
const SELECTION_ADMISSION_SQL: &str = "SELECT principal, admission_id, answer_json
    FROM routing_v1_admission
    WHERE json_valid(body_json) AND json_extract(body_json, '$.decision_id') = ?1
    ORDER BY created_at_ms DESC, rowid DESC LIMIT 1";
const BOUND_ACCOUNT_DECISION_SQL: &str = "SELECT d.decision_json
    FROM account_admission AS a
    LEFT JOIN account_decision AS d ON d.decision_id = a.decision_id
    WHERE a.model_decision_id = ?1 AND a.pin_id = ?2 AND a.admission_id = ?3
    LIMIT 2";

/// What a v1 decision is bound to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct V1Decision {
    pub decision_id: String,
    /// The route principal that selected it (`reserved:<module>`, ...).
    pub principal: String,
    pub consumer: String,
    pub allowed_account_class: AllowedAccountClass,
    pub project_id: Option<String>,
    pub provider: String,
    pub model: String,
    pub variant: Option<String>,
    /// The runner module the answer named.
    pub runner_module: String,
    pub affinity: Option<String>,
    pub created_at_ms: i64,
    pub expires_at_ms: i64,
}

/// The columns [`binding_from_row`] reads, in its order.
pub(super) const BINDING_COLUMNS: &str =
    "decision_id, principal, consumer, project_id, provider, model, variant,
     runner_module, affinity, created_at_ms, expires_at_ms, allowed_account_class";

pub(super) fn binding_from_row(row: &Row<'_>) -> rusqlite::Result<V1Decision> {
    Ok(V1Decision {
        decision_id: row.get(0)?,
        principal: row.get(1)?,
        consumer: row.get(2)?,
        project_id: row.get(3)?,
        provider: row.get(4)?,
        model: row.get(5)?,
        variant: row.get(6)?,
        runner_module: row.get(7)?,
        affinity: row.get(8)?,
        created_at_ms: row.get(9)?,
        expires_at_ms: row.get(10)?,
        allowed_account_class: AllowedAccountClass::parse(&row.get::<_, String>(11)?).map_err(
            |error| {
                rusqlite::Error::FromSqlConversionFailure(
                    11,
                    rusqlite::types::Type::Text,
                    error.into(),
                )
            },
        )?,
    })
}

/// Everything that one successful selection leaves behind. It's written in one
/// command, so that no crash and no failed insert leaves a decision in the job
/// counts that nobody can use.
pub struct SelectionWrite<'a> {
    /// The ledger row, except for what `facts` says as well.
    pub ledger: &'a DecisionInput,
    pub selected_harness: Option<&'a str>,
    /// The login that serves the decision, when it is known already.
    pub provider_identity: Option<&'a ProviderOutcome>,
    pub binding: &'a V1Decision,
    pub facts: &'a DecisionFacts,
    /// The answer as sent.
    pub answer_json: &'a str,
}

/// A [`SelectionWrite`] in the form of its rows. Parsing and compressing are
/// done, so the command that writes it only runs inserts.
pub struct PreparedSelection {
    ledger: LedgerRow,
    catalog_fingerprint: String,
    binding: V1Decision,
    facts_json: String,
    answer_json: String,
}

/// The first body recorded under an idempotency key, and the answer it got.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct V1Recorded {
    pub body_json: String,
    pub answer_json: String,
}

pub struct V1AdmissionReplay {
    pub recorded: V1Recorded,
    pub pin_id: Option<String>,
    pub cost_fact: Option<String>,
}

pub enum V1AdmissionWrite {
    Inserted(V1Recorded),
    Standing(V1Recorded),
}

pub struct V1SelectionAdmission {
    pub principal: String,
    pub admission_id: String,
    pub answer_json: String,
}

impl SqliteRouteStateStore {
    pub fn v1_create_panel(
        &self,
        id: &str,
        principal: &str,
        state_json: &str,
        now_ms: i64,
    ) -> RouteStateResult<()> {
        self.store.with_conn(|c: &Connection| {
            c.execute("INSERT INTO routing_v1_panel(panel_id, principal, state_json, created_at_ms) VALUES (?1, ?2, ?3, ?4)",
                params![id, principal, state_json, now_ms]).map(|_| ())
        }).map_err(err)
    }

    pub fn v1_panel(&self, id: &str, principal: &str) -> RouteStateResult<Option<String>> {
        self.store
            .with_conn(|c: &Connection| {
                c.query_row(PANEL_READ_SQL, params![id, principal], |row| row.get(0))
                    .optional()
            })
            .map_err(err)
    }

    pub fn v1_update_panel(&self, id: &str, state_json: &str) -> RouteStateResult<()> {
        self.store
            .with_conn(|c: &Connection| update_panel(c, id, state_json))
            .map_err(err)
    }

    pub fn record_usage_service_tier(
        &self,
        usage_id: &str,
        applied: Option<&str>,
        served: Option<&str>,
        cost_usd: Option<f64>,
    ) -> RouteStateResult<()> {
        self.store
            .with_conn(|c: &Connection| {
                c.execute(
                    "UPDATE model_route_usage SET service_tier_applied=?2,
                 service_tier_served=?3, service_tier_price_status=?4,
                 service_tier_cost_usd=?5 WHERE id=?1",
                    params![
                        usage_id,
                        applied,
                        served,
                        if served.is_some() && cost_usd.is_none() {
                            Some("served_unpriced")
                        } else if served.is_some() {
                            Some("confirmed")
                        } else if applied.is_some() {
                            Some("unconfirmed_estimate")
                        } else {
                            None
                        },
                        cost_usd
                    ],
                )
                .map(|_| ())
            })
            .map_err(err)
    }

    /// Bind a decision and, when it carries an affinity key, make it the key's
    /// previous decision, in one transaction.
    pub fn v1_record_decision(&self, decision: &V1Decision) -> RouteStateResult<()> {
        let decision = decision.to_owned();
        self.account_command(crate::AccountCommandKind::Selection, move |tx| {
            tx.v1_record_decision(&decision)
        })
    }

    /// Write a selection: its ledger row with the marks of ungraded models, its
    /// binding with the facts and the answer, and its affinity.
    pub fn v1_record_selection(&self, selection: &SelectionWrite<'_>) -> RouteStateResult<()> {
        let facts = selection.facts;
        let prepared = PreparedSelection {
            ledger: LedgerRow::prepare(
                selection.ledger,
                selection.selected_harness,
                None,
                facts.task.as_ref().map(|task| task.task_id.as_str()),
                Some(facts),
                selection.provider_identity,
            )?,
            // Computed here because a value computed inside a command isn't
            // kept: every selection after a catalog change would hash the
            // whole catalog again, on the writer.
            catalog_fingerprint: self.catalog_fingerprint()?,
            binding: selection.binding.clone(),
            facts_json: serde_json::to_string(facts).map_err(err)?,
            answer_json: selection.answer_json.to_owned(),
        };
        self.account_command(crate::AccountCommandKind::Selection, move |tx| {
            tx.v1_record_selection(&prepared)
        })
    }

    /// Bind a decision as a version did that kept no facts with a binding.
    #[cfg(any(test, feature = "test-support"))]
    pub fn v1_record_older_selection_for_test(
        &self,
        decision: &V1Decision,
        answer_json: Option<&str>,
    ) -> RouteStateResult<()> {
        let decision = decision.to_owned();
        let answer_json = answer_json.map(str::to_owned);
        self.account_command(crate::AccountCommandKind::Selection, move |tx| {
            tx.bind_selection(&decision, None, answer_json.as_deref())
        })
    }

    /// Return selection-time facts, never a reconstruction from today's catalog.
    pub fn v1_selection_json(&self, decision_id: &str) -> RouteStateResult<Option<String>> {
        self.store
            .with_conn(|c: &Connection| {
                c.query_row(
                    "SELECT selection_json FROM routing_v1_decision WHERE decision_id = ?1",
                    params![decision_id],
                    |row| row.get::<_, Option<String>>(0),
                )
                .optional()
                .map(Option::flatten)
            })
            .map_err(err)
    }

    /// Latest admitted serving identity under a selection. Continuation offers
    /// carry previous_decision_id instead and do not move this binding.
    pub fn v1_selection_admission(
        &self,
        decision_id: &str,
    ) -> RouteStateResult<Option<V1SelectionAdmission>> {
        self.store
            .with_read(|c: &Connection| {
                c.query_row(SELECTION_ADMISSION_SQL, params![decision_id], |row| {
                    Ok(V1SelectionAdmission {
                        principal: row.get(0)?,
                        admission_id: row.get(1)?,
                        answer_json: row.get(2)?,
                    })
                })
                .optional()
            })
            .map_err(err)
    }

    /// Explain a particular v1 admission, not another use of the same model
    /// decision or pin. Ambiguous matches do not establish provenance.
    pub fn v1_bound_account_decision(
        &self,
        model_decision_id: &str,
        pin_id: &str,
        admission_id: &str,
    ) -> RouteStateResult<Option<String>> {
        self.store
            .with_conn(|c: &Connection| {
                let mut stmt = c.prepare_cached(BOUND_ACCOUNT_DECISION_SQL)?;
                let mut rows = stmt.query(params![model_decision_id, pin_id, admission_id])?;
                let Some(row) = rows.next()? else {
                    return Ok(None);
                };
                let decision = row.get(0)?;
                Ok(if rows.next()?.is_none() {
                    decision
                } else {
                    None
                })
            })
            .map_err(err)
    }

    /// The binding of `decision_id`, whoever selected it. Callers check the
    /// principal or runner themselves so a refusal never says which it was.
    /// Read on a pooled reader: account requests call this before queuing
    /// their writer command, and the writer connection is held for whole
    /// batches.
    pub fn v1_decision(&self, decision_id: &str) -> RouteStateResult<Option<V1Decision>> {
        self.store
            .with_read(|c: &Connection| {
                c.query_row(
                    &format!(
                        "SELECT {BINDING_COLUMNS} FROM routing_v1_decision WHERE decision_id = ?1"
                    ),
                    params![decision_id],
                    binding_from_row,
                )
                .optional()
            })
            .map_err(err)
    }

    /// The previous decision for a live route affinity key. A failure report
    /// ends that decision's preference, but never a newer decision's preference.
    pub fn v1_affinity_decision(
        &self,
        principal: &str,
        consumer: &str,
        affinity: &str,
    ) -> RouteStateResult<Option<V1Decision>> {
        let decision_id: Option<String> = self
            .store
            .with_conn(|c: &Connection| {
                c.query_row(
                    AFFINITY_READ_SQL,
                    params![principal, consumer, affinity],
                    |row| row.get(0),
                )
                .optional()
            })
            .map_err(err)?;
        match decision_id {
            Some(id) => self.v1_decision(&id),
            None => Ok(None),
        }
    }

    /// The first report on `decision_id`, if one was recorded.
    pub fn v1_report(&self, decision_id: &str) -> RouteStateResult<Option<V1Recorded>> {
        self.store
            .with_conn(|c: &Connection| {
                c.query_row(
                    "SELECT body_json, answer_json FROM routing_v1_report WHERE decision_id = ?1",
                    params![decision_id],
                    |row| {
                        Ok(V1Recorded {
                            body_json: row.get(0)?,
                            answer_json: row.get(1)?,
                        })
                    },
                )
                .optional()
            })
            .map_err(err)
    }

    /// Record the first report on a decision. A failure ends route affinity
    /// only while it still names this decision; account affinity is separate.
    /// Returns the report
    /// that stands: this one, or one another caller recorded first.
    pub fn v1_record_report(
        &self,
        decision_id: &str,
        report_id: &str,
        recorded: &V1Recorded,
        failed: bool,
        now_ms: i64,
    ) -> RouteStateResult<V1Recorded> {
        let decision_id = decision_id.to_owned();
        let report_id = report_id.to_owned();
        let recorded = recorded.to_owned();
        self.account_command(crate::AccountCommandKind::Maintenance, move |tx| {
            tx.v1_record_report(&decision_id, &report_id, &recorded, failed, now_ms)
        })
    }

    /// The first v1 admission a runner made under `admission_id`, read on a
    /// pooled reader like [`Self::v1_decision`].
    pub fn v1_admission(
        &self,
        principal: &str,
        admission_id: &str,
    ) -> RouteStateResult<Option<V1Recorded>> {
        self.store
            .with_read(|c| read_admission(c, principal, admission_id))
            .map_err(err)
    }

    /// Fetch the original reply and the stored pin ID and cost fact in one
    /// reader snapshot. Session admissions use separate keys for the runner's
    /// replay record and the allocator's record.
    pub fn v1_admission_replay(
        &self,
        principal: &str,
        admission_id: &str,
        allocator_principal: &str,
        allocator_id: &str,
    ) -> RouteStateResult<Option<V1AdmissionReplay>> {
        self.account_read(|tx| {
            // A fresh admission has no reply to prove. Check the replay key
            // before joining the allocator's admission and cost evidence.
            let recorded = tx
                .conn
                .prepare_cached(ADMISSION_READ_SQL)
                .and_then(|mut statement| statement.exists(params![principal, admission_id]))
                .map_err(err)?;
            if !recorded {
                return Ok(None);
            }
            tx.conn
                .prepare_cached(&admission_replay_sql())
                .and_then(|mut statement| {
                    statement
                        .query_row(
                            params![principal, admission_id, allocator_principal, allocator_id],
                            |row| {
                                Ok(V1AdmissionReplay {
                                    recorded: V1Recorded {
                                        body_json: row.get(0)?,
                                        answer_json: row.get(1)?,
                                    },
                                    pin_id: row.get(2)?,
                                    cost_fact: row.get(3)?,
                                })
                            },
                        )
                        .optional()
                })
                .map_err(err)
        })
    }

    /// Record a runner's first v1 admission under `admission_id`. Returns the
    /// admission that stands: this one, or one recorded first.
    pub fn v1_record_admission(
        &self,
        principal: &str,
        admission_id: &str,
        recorded: &V1Recorded,
        now_ms: i64,
    ) -> RouteStateResult<V1Recorded> {
        let principal = principal.to_owned();
        let admission_id = admission_id.to_owned();
        let recorded = recorded.to_owned();
        self.account_command(crate::AccountCommandKind::Maintenance, move |tx| {
            match tx.v1_record_admission(&principal, &admission_id, &recorded, now_ms)? {
                V1AdmissionWrite::Inserted(row) | V1AdmissionWrite::Standing(row) => Ok(row),
            }
        })
    }
}

fn update_panel(connection: &Connection, id: &str, state_json: &str) -> rusqlite::Result<()> {
    connection
        .execute(
            "UPDATE routing_v1_panel SET state_json=?2 WHERE panel_id=?1",
            params![id, state_json],
        )
        .map(|_| ())
}

impl crate::AccountTx<'_> {
    pub fn v1_replace_panel_with_probe(
        &self,
        id: &str,
        state_json: &str,
        previous: &str,
        now: i64,
    ) -> RouteStateResult<()> {
        #[cfg(any(test, feature = "test-support"))]
        let _writer_entry =
            crate::writer_entry_trace::enter("account_tx::routing_v1::v1_replace_panel_with_probe");
        update_panel(self.conn, id, state_json).map_err(err)?;
        self.release_unused_decision_probe(previous, now)
    }
}

impl crate::AccountTx<'_> {
    /// Read the first v1 admission by key in the writer's transaction.
    pub fn v1_admission(
        &self,
        principal: &str,
        admission_id: &str,
    ) -> RouteStateResult<Option<V1Recorded>> {
        #[cfg(any(test, feature = "test-support"))]
        let _writer_entry =
            crate::writer_entry_trace::enter("account_tx::routing_v1::v1_admission");
        read_admission(self.conn, principal, admission_id).map_err(err)
    }

    /// Record the public replay answer and report whether this command won the admission ID.
    pub fn v1_record_admission(
        &self,
        principal: &str,
        admission_id: &str,
        recorded: &V1Recorded,
        now_ms: i64,
    ) -> RouteStateResult<V1AdmissionWrite> {
        #[cfg(any(test, feature = "test-support"))]
        let _writer_entry =
            crate::writer_entry_trace::enter("account_tx::routing_v1::v1_record_admission");
        let inserted = self
            .conn
            .execute(
                "INSERT INTO routing_v1_admission
             (principal, admission_id, body_json, answer_json, created_at_ms)
             VALUES (?1, ?2, ?3, ?4, ?5)
             ON CONFLICT(principal, admission_id) DO NOTHING",
                params![
                    principal,
                    admission_id,
                    recorded.body_json,
                    recorded.answer_json,
                    now_ms
                ],
            )
            .map_err(err)?;
        let first = self
            .conn
            .query_row(
                "SELECT body_json, answer_json FROM routing_v1_admission
             WHERE principal = ?1 AND admission_id = ?2",
                params![principal, admission_id],
                |row| {
                    Ok(V1Recorded {
                        body_json: row.get(0)?,
                        answer_json: row.get(1)?,
                    })
                },
            )
            .map_err(err)?;
        Ok(if inserted == 0 {
            V1AdmissionWrite::Standing(first)
        } else {
            V1AdmissionWrite::Inserted(first)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dev_descriptor;

    #[test]
    fn a_writer_v1_admission_read_matches_the_pooled_read_without_writing() {
        let store = store("writer-v1-admission-read");
        let principal = "reserved:fixture-runner";
        let recorded = V1Recorded {
            body_json: "{}".into(),
            answer_json: "{\"decision_id\":\"fixture-decision\"}".into(),
        };
        store
            .v1_record_admission(principal, "fixture-good", &recorded, 1)
            .unwrap();
        store.with_writer_for_test(|conn| conn.execute(
            "INSERT INTO routing_v1_admission VALUES(?1, 'fixture-malformed', '{}', X'ff', 1)", [principal],
        )).unwrap();
        let changes = |store: &SqliteRouteStateStore| {
            store
                .with_writer_for_test(|conn| Ok(conn.total_changes()))
                .unwrap()
        };
        let before = changes(&store);
        for (id, expected) in [("fixture-good", Some(recorded)), ("fixture-missing", None)] {
            let pooled = store.v1_admission(principal, id).unwrap();
            let writer = store
                .account_command(crate::AccountCommandKind::Replay, move |tx| {
                    tx.v1_admission(principal, id)
                })
                .unwrap();
            assert_eq!(pooled, expected);
            assert_eq!(writer, expected);
        }
        let malformed = "fixture-malformed";
        let pooled = store.v1_admission(principal, malformed).unwrap_err();
        let writer = store
            .account_command(crate::AccountCommandKind::Replay, move |tx| {
                tx.v1_admission(principal, malformed)
            })
            .unwrap_err();
        let decode_error = "Invalid column type Blob at index: 1, name: answer_json";
        assert!(pooled.to_string().ends_with(decode_error), "{pooled}");
        assert!(writer.to_string().ends_with(decode_error), "{writer}");
        assert_eq!(changes(&store), before);
    }

    #[test]
    fn admission_replay_proof_uses_only_keyed_seeks() {
        let store = store("admission-replay-plan");
        store
            .store
            .with_read(|conn| {
                let args = ["runner", "admission", "owner", "scoped-id"];
                let sql = admission_replay_sql();
                let mut query = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?;
                let plan = query
                    .query_map(args, |row| row.get::<_, String>(3))?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                for table in [
                    "routing_v1_admission",
                    "account_admission",
                    "account_decision",
                ] {
                    assert!(
                        plan.iter().any(|entry| entry.starts_with("SEARCH ")
                            && entry.contains(&format!("sqlite_autoindex_{table}_1"))),
                        "{plan:?}"
                    );
                }
                assert!(
                    !plan.iter().any(|entry| entry.starts_with("SCAN a")
                        || entry.starts_with("SCAN d")
                        || entry.starts_with("SCAN v")),
                    "{plan:?}"
                );

                let mut explain = conn.prepare(&format!("EXPLAIN {sql}"))?;
                let program = explain
                    .query_map(args, |row| {
                        Ok((
                            row.get::<_, i64>(0)?,
                            row.get::<_, String>(1)?,
                            row.get::<_, i64>(2)?,
                            row.get::<_, i64>(3)?,
                        ))
                    })?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                let seek = |name| -> rusqlite::Result<_> {
                    let root: i64 = conn.query_row(
                        "SELECT rootpage FROM sqlite_schema WHERE name=?1",
                        [name],
                        |row| row.get(0),
                    )?;
                    let (_, _, cursor, _) = program
                        .iter()
                        .find(|(_, op, _, p2)| op == "OpenRead" && *p2 == root)
                        .unwrap();
                    Ok(program
                        .iter()
                        .find(|(_, op, p1, _)| op == "SeekGE" && p1 == cursor)
                        .unwrap())
                };
                let (v1_seek, _, _, v1_miss) = seek("sqlite_autoindex_routing_v1_admission_1")?;
                let (allocator_seek, _, _, _) = seek("sqlite_autoindex_account_admission_1")?;
                assert!(
                    v1_seek < allocator_seek && allocator_seek < v1_miss,
                    "a missing v1 row must jump over the allocator lookup: {program:?}"
                );
                Ok(())
            })
            .unwrap();
    }

    fn store(label: &str) -> SqliteRouteStateStore {
        let dir = cortexkit_test_support::scratch_root().join(format!(
            "routing-v1-store-{label}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .subsec_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        SqliteRouteStateStore::open(&dev_descriptor(
            "routing-v1-store-test",
            dir.join("store.db").to_string_lossy().into_owned(),
        ))
        .unwrap()
    }

    fn decision(id: &str, affinity: Option<&str>) -> V1Decision {
        V1Decision {
            decision_id: id.into(),
            principal: "reserved:consumer".into(),
            consumer: "summary".into(),
            allowed_account_class: AllowedAccountClass::NotPayPerToken,
            project_id: None,
            provider: "p".into(),
            model: "m".into(),
            variant: None,
            runner_module: "runner".into(),
            affinity: affinity.map(str::to_owned),
            created_at_ms: 1,
            expires_at_ms: 2,
        }
    }

    /// Account requests read their decision with its facts and any earlier
    /// admission before queuing a writer command. Those reads must not wait
    /// for the writer connection, which the account writer holds for a whole
    /// batch (or a state reload).
    #[test]
    fn request_path_reads_do_not_wait_for_the_writer_connection() {
        let store = std::sync::Arc::new(store("pooled-reads"));
        store.v1_record_decision(&decision("held", None)).unwrap();
        let (holding_tx, holding) = std::sync::mpsc::channel();
        let (release_tx, release) = std::sync::mpsc::channel::<()>();
        let writer = {
            let store = store.clone();
            std::thread::spawn(move || {
                store
                    .store
                    .with_conn(|_| {
                        holding_tx.send(()).unwrap();
                        release.recv().ok();
                        Ok(())
                    })
                    .unwrap();
            })
        };
        holding.recv().unwrap();
        let (done_tx, done) = std::sync::mpsc::channel();
        let reader = {
            let store = store.clone();
            std::thread::spawn(move || {
                let decision = store.bound_decision("held").unwrap();
                let ledger = store.unbound_decision("held").unwrap();
                let admission = store.v1_admission("reserved:runner", "none").unwrap();
                done_tx
                    .send((decision.is_some(), ledger.is_none(), admission.is_none()))
                    .unwrap();
            })
        };
        let answer = done.recv_timeout(std::time::Duration::from_secs(5));
        release_tx.send(()).unwrap();
        writer.join().unwrap();
        reader.join().unwrap();
        assert_eq!(
            answer.expect("the reads waited for the held writer connection"),
            (true, true, true)
        );
    }

    #[test]
    fn principal_keyed_reads_keep_indexed_seeks() {
        let store = store("rename-plans");
        for (sql, index) in [
            (PANEL_READ_SQL, "sqlite_autoindex_routing_v1_panel_1"),
            (AFFINITY_READ_SQL, "sqlite_autoindex_routing_v1_affinity_1"),
            (
                ADMISSION_READ_SQL,
                "sqlite_autoindex_routing_v1_admission_1",
            ),
        ] {
            store
                .store
                .with_conn(|c| {
                    let mut stmt = c.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?;
                    let count = stmt.parameter_count();
                    let plan: Vec<String> = stmt
                        .query_map(
                            rusqlite::params_from_iter(
                                std::iter::repeat("reserved:prefrontal").take(count),
                            ),
                            |r| r.get(3),
                        )?
                        .collect::<rusqlite::Result<_>>()?;
                    assert!(
                        plan.iter()
                            .any(|s| s.contains("SEARCH") && s.contains(index)),
                        "{plan:?}"
                    );
                    assert!(!plan.iter().any(|s| s.starts_with("SCAN ")), "{plan:?}");
                    Ok(())
                })
                .unwrap();
        }
    }

    #[test]
    fn selection_admission_explanation_seeks_by_decision_in_latest_first_order() {
        let store = store("selection-admission-plan");
        let plan: Vec<String> = store
            .store
            .with_read(|c| {
                let mut statement =
                    c.prepare(&format!("EXPLAIN QUERY PLAN {SELECTION_ADMISSION_SQL}"))?;
                let steps = statement.query_map(["selection"], |row| row.get(3))?;
                steps.collect()
            })
            .unwrap();
        assert_eq!(plan.len(), 1, "{plan:?}");
        assert!(
            plan[0].starts_with(
                "SEARCH routing_v1_admission USING INDEX routing_v1_admission_by_decision_time"
            ),
            "{plan:?}"
        );
    }

    #[test]
    fn selection_admission_explanation_keeps_last_row_at_equal_times() {
        let store = store("selection-admission-order");
        let mut selection = decision("selection", None);
        selection.created_at_ms = 100;
        selection.expires_at_ms = 200;
        store.v1_record_decision(&selection).unwrap();
        let bound = r#"{"decision_id":"selection"}"#;
        for (admission, body, at) in [
            ("first", bound, 90),
            ("last-tie", bound, 90),
            ("older-time", bound, 80),
            ("other-selection", r#"{"decision_id":"other"}"#, 110),
            ("continued", r#"{"previous_decision_id":"selection"}"#, 120),
            ("malformed", "not json", 130),
        ] {
            store
                .v1_record_admission(
                    "reserved:runner",
                    admission,
                    &V1Recorded {
                        body_json: body.into(),
                        answer_json: format!(r#"{{"admission":"{admission}"}}"#),
                    },
                    at,
                )
                .unwrap();
        }
        let found = store.v1_selection_admission("selection").unwrap().unwrap();
        assert_eq!(found.admission_id, "last-tie");
        assert_eq!(found.principal, "reserved:runner");
        assert_eq!(found.answer_json, r#"{"admission":"last-tie"}"#);
        assert!(store.v1_selection_admission("missing").unwrap().is_none());
    }

    #[test]
    fn bound_account_explanation_uses_indexed_admission_and_decision_lookups() {
        let store = store("bound-explain-plan");
        store
            .store
            .with_conn(|c| {
                let mut stmt =
                    c.prepare(&format!("EXPLAIN QUERY PLAN {BOUND_ACCOUNT_DECISION_SQL}"))?;
                let plan: Vec<String> = stmt
                    .query_map(params!["selection", "pin", "admission"], |row| row.get(3))?
                    .collect::<rusqlite::Result<_>>()?;
                assert!(
                    plan.iter().any(|line| {
                        line.contains("SEARCH a USING INDEX")
                            && (line.contains("account_admission_model_decision")
                                || line.contains("account_admission_by_pin"))
                    }),
                    "{plan:?}"
                );
                assert!(
                    plan.iter().any(|line| line
                        .contains("SEARCH d USING INDEX sqlite_autoindex_account_decision_1")),
                    "{plan:?}"
                );
                assert!(
                    !plan.iter().any(|line| line.starts_with("SCAN ")),
                    "{plan:?}"
                );
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn selection_snapshot_migrates_without_inventing_old_capacities_and_survives_reopen() {
        let path = cortexkit_test_support::scratch_root().join(format!(
            "routing-selection-migration-{}-{}.db",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let descriptor = dev_descriptor("selection-migration", path.to_string_lossy().into_owned());
        let old = SqliteRouteStateStore::open_at_version_for_test(&descriptor, 76).unwrap();
        old.v1_record_decision(&decision("old", None)).unwrap();
        drop(old);
        let upgraded = SqliteRouteStateStore::open(&descriptor).unwrap();
        assert!(upgraded.v1_decision("old").unwrap().is_some());
        assert_eq!(upgraded.v1_selection_json("old").unwrap(), None);
        let snapshot = r#"{"context_window":100000,"max_output_tokens":20000,"runner":{"module":"runner","harness":"program","auth":{"credential_id":"public-key-id"}}}"#;
        upgraded
            .v1_record_older_selection_for_test(&decision("new", Some("affinity")), Some(snapshot))
            .unwrap();
        upgraded
            .v1_record_decision(&decision("account-allocation", None))
            .unwrap();
        drop(upgraded);
        let reopened = SqliteRouteStateStore::open(&descriptor).unwrap();
        assert_eq!(
            reopened.v1_selection_json("new").unwrap().as_deref(),
            Some(snapshot)
        );
        assert_eq!(reopened.v1_selection_json("old").unwrap(), None);
        assert_eq!(
            reopened.v1_selection_json("account-allocation").unwrap(),
            None
        );
    }

    #[test]
    fn a_failure_ends_only_its_current_route_affinity() {
        let store = store("affinity");
        store
            .v1_record_decision(&decision("d1", Some("k")))
            .unwrap();
        store
            .v1_record_decision(&decision("d2", Some("k")))
            .unwrap();
        let previous = store
            .v1_affinity_decision("reserved:consumer", "summary", "k")
            .unwrap()
            .unwrap();
        assert_eq!(previous.decision_id, "d2");

        // A failure report on an older decision leaves the preference alone.
        let body = V1Recorded {
            body_json: "{}".into(),
            answer_json: "{}".into(),
        };
        store.v1_record_report("d1", "r1", &body, true, 5).unwrap();
        assert_eq!(
            store
                .v1_affinity_decision("reserved:consumer", "summary", "k")
                .unwrap()
                .unwrap()
                .decision_id,
            "d2"
        );

        // A failure report on the current decision ends route affinity.
        store.v1_record_report("d2", "r2", &body, true, 6).unwrap();
        assert!(store
            .v1_affinity_decision("reserved:consumer", "summary", "k")
            .unwrap()
            .is_none());

        // The next decision for the key starts the preference again.
        store
            .v1_record_decision(&decision("d3", Some("k")))
            .unwrap();
        assert_eq!(
            store
                .v1_affinity_decision("reserved:consumer", "summary", "k")
                .unwrap()
                .unwrap()
                .decision_id,
            "d3"
        );
        store.v1_record_report("d2", "r2", &body, true, 7).unwrap();
        store.v1_record_report("d3", "r3", &body, false, 8).unwrap();
        assert_eq!(
            store
                .v1_affinity_decision("reserved:consumer", "summary", "k")
                .unwrap()
                .unwrap()
                .decision_id,
            "d3"
        );
    }

    #[test]
    fn the_first_report_and_admission_stand() {
        let store = store("first-stands");
        store.v1_record_decision(&decision("d1", None)).unwrap();
        let first = V1Recorded {
            body_json: "first".into(),
            answer_json: "a1".into(),
        };
        let second = V1Recorded {
            body_json: "second".into(),
            answer_json: "a2".into(),
        };
        assert_eq!(
            store
                .v1_record_report("d1", "r1", &first, false, 1)
                .unwrap(),
            first
        );
        assert_eq!(
            store
                .v1_record_report("d1", "r2", &second, true, 2)
                .unwrap(),
            first
        );
        assert_eq!(store.v1_report("d1").unwrap(), Some(first.clone()));

        assert_eq!(
            store
                .v1_record_admission("reserved:runner", "adm", &first, 1)
                .unwrap(),
            first
        );
        assert_eq!(
            store
                .v1_record_admission("reserved:runner", "adm", &second, 2)
                .unwrap(),
            first
        );
        assert!(store
            .v1_admission("reserved:other", "adm")
            .unwrap()
            .is_none());
    }
}

impl crate::AccountTx<'_> {
    pub fn v1_record_decision(&self, decision: &V1Decision) -> RouteStateResult<()> {
        #[cfg(any(test, feature = "test-support"))]
        let _writer_entry =
            crate::writer_entry_trace::enter("account_tx::routing_v1::v1_record_decision");
        self.bind_selection(decision, None, None)
    }

    pub fn v1_record_selection(&self, selection: &PreparedSelection) -> RouteStateResult<()> {
        #[cfg(any(test, feature = "test-support"))]
        let _writer_entry =
            crate::writer_entry_trace::enter("account_tx::routing_v1::v1_record_selection");
        self.command_sql(|c| selection.ledger.insert(c, &selection.catalog_fingerprint))
            .map_err(err)?;
        self.bind_selection(
            &selection.binding,
            Some(&selection.facts_json),
            Some(&selection.answer_json),
        )
    }

    fn bind_selection(
        &self,
        decision: &V1Decision,
        facts_json: Option<&str>,
        answer_json: Option<&str>,
    ) -> RouteStateResult<()> {
        self.command_sql(|c: &Connection| {
                let tx = c;
                tx.execute(
                    "INSERT INTO routing_v1_decision
                       (decision_id, principal, consumer, project_id, provider, model, variant,
                         runner_module, affinity, created_at_ms, expires_at_ms, allowed_account_class)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)",
                    params![
                        decision.decision_id,
                        decision.principal,
                        decision.consumer,
                        decision.project_id,
                        decision.provider,
                        decision.model,
                        decision.variant,
                        decision.runner_module,
                        decision.affinity,
                        decision.created_at_ms,
                        decision.expires_at_ms,
                        decision.allowed_account_class.as_str(),
                    ],
                )?;
                if let Some(answer_json) = answer_json {
                    tx.execute("UPDATE routing_v1_decision SET selection_json=?2 WHERE decision_id=?1",
                        params![decision.decision_id, answer_json])?;
                }
                if let Some(facts_json) = facts_json {
                    tx.execute("UPDATE routing_v1_decision SET facts_json=?2 WHERE decision_id=?1",
                        params![decision.decision_id, facts_json])?;
                }
                if let Some(affinity) = &decision.affinity {
                    tx.execute(
                        "INSERT INTO routing_v1_affinity
                           (principal, consumer, affinity, decision_id, updated_at_ms, ended_at_ms)
                         VALUES (?1, ?2, ?3, ?4, ?5, NULL)
                         ON CONFLICT(principal, consumer, affinity) DO UPDATE SET
                           decision_id = excluded.decision_id,
                           updated_at_ms = excluded.updated_at_ms,
                           ended_at_ms = NULL",
                        params![
                            decision.principal,
                            decision.consumer,
                            affinity,
                            decision.decision_id,
                            decision.created_at_ms,
                        ],
                    )?;
                }
                Ok(())
            })
            .map_err(err)
    }

    pub fn v1_record_report(
        &self,
        decision_id: &str,
        report_id: &str,
        recorded: &V1Recorded,
        failed: bool,
        now_ms: i64,
    ) -> RouteStateResult<V1Recorded> {
        #[cfg(any(test, feature = "test-support"))]
        let _writer_entry =
            crate::writer_entry_trace::enter("account_tx::routing_v1::v1_record_report");
        self.command_sql(|c: &Connection| {
            let tx = c;
            let inserted = tx.execute(
                "INSERT INTO routing_v1_report
                       (decision_id, report_id, body_json, answer_json, created_at_ms)
                     VALUES (?1, ?2, ?3, ?4, ?5)
                     ON CONFLICT(decision_id) DO NOTHING",
                params![
                    decision_id,
                    report_id,
                    recorded.body_json,
                    recorded.answer_json,
                    now_ms
                ],
            )?;
            if inserted == 1 && failed {
                tx.execute(END_DECISION_AFFINITY_SQL, params![decision_id, now_ms])?;
            }
            let standing = tx.query_row(
                "SELECT body_json, answer_json FROM routing_v1_report WHERE decision_id = ?1",
                params![decision_id],
                |row| {
                    Ok(V1Recorded {
                        body_json: row.get(0)?,
                        answer_json: row.get(1)?,
                    })
                },
            )?;

            Ok(standing)
        })
        .map_err(err)
    }
}
