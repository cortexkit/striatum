use crate::{err, AccountTx, RouteStateResult, SqliteRouteStateStore};
use rusqlite::{params, OptionalExtension};

/// A definite catalog answer. An incomplete list or disconnection is not a new answer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ModelSpendCatalog {
    LimitsKnown,
    CompleteWithoutProvider,
    Legacy,
}

/// A bounded fact learned from a spending check. `Unknown` means no fact was
/// learned. If the owner returned a valid verdict but supplied no recognized
/// limits word, use `Set` so an outage cannot allow unchecked spending.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ModelSpendLimits {
    #[default]
    Unknown,
    None,
    Set,
}

/// The last definite catalog answer and model limits fact. The owner is a
/// module id, not a binding or process id. No request or ordering data survives
/// the process. When several enabled modules can check spending, one module's
/// `None` doesn't justify spending unchecked. Keep the word but mark the
/// ambiguity so it also blocks unchecked spending after a restart.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ModelSpendState {
    pub catalog: Option<ModelSpendCatalog>,
    pub owner_module_id: Option<String>,
    pub limits: ModelSpendLimits,
    pub multiple_owners: bool,
}

pub struct ContinuationCardRecord {
    pub run: (String, String),
    pub selection: String,
    pub recorded: crate::V1Recorded,
    pub started: bool,
}

impl AccountTx<'_> {
    /// Include earlier answers even when a run has since received an offer.
    /// Only started runs restore an unresolved card's issuer as a spending
    /// restriction. Closed runs' saved replies still need resolution markers
    /// if another admission resolves the same card.
    pub fn continuation_card_history(&self) -> RouteStateResult<Vec<ContinuationCardRecord>> {
        #[cfg(any(test, feature = "test-support"))]
        let _writer_entry = crate::writer_entry_trace::enter(
            "account_tx::model_spend_state::continuation_card_history",
        );
        let mut stmt = self
            .conn
            .prepare(
                "SELECT c.principal, c.admission_id, c.selection_id, c.request_json, c.answer_json,
                            COALESCE(a.state = 'started' AND a.run_id = c.run_id, 0)
                     FROM account_continue c
                     LEFT JOIN account_admission a ON a.principal = c.principal
                         AND a.admission_id = c.admission_id
                     WHERE CASE WHEN json_valid(c.answer_json)
                           THEN json_type(c.answer_json, '$.detail.card_id') = 'text'
                           ELSE a.state = 'started' AND a.run_id = c.run_id END",
            )
            .map_err(err)?;
        let rows = stmt
            .query_map([], |row| {
                Ok(ContinuationCardRecord {
                    run: (row.get(0)?, row.get(1)?),
                    selection: row.get(2)?,
                    recorded: crate::V1Recorded {
                        body_json: row.get(3)?,
                        answer_json: row.get(4)?,
                    },
                    started: row.get(5)?,
                })
            })
            .map_err(err)?;
        rows.collect::<rusqlite::Result<_>>().map_err(err)
    }
}

impl SqliteRouteStateStore {
    /// A fresh selection does not name the earlier selection ID, so look up
    /// its outstanding spending pause by the started admission and run ID.
    /// Start with the small started-run index, not all historical replies.
    /// An intervening quota pause says nothing about an outstanding card.
    pub fn pending_continuation_cards(
        &self,
    ) -> RouteStateResult<Vec<((String, String), crate::V1Recorded)>> {
        self.store
            .with_read(|conn| {
                let mut stmt = conn.prepare(
                    "SELECT a.principal, a.admission_id, c.request_json, c.answer_json
                     FROM account_admission a CROSS JOIN account_continue c
                     WHERE a.state = 'started' AND c.rowid = (
                         SELECT x.rowid FROM account_continue x
                         WHERE x.principal = a.principal AND x.admission_id = a.admission_id
                           AND x.run_id = a.run_id
                           AND (x.decision_id IS NOT NULL OR
                                json_extract(x.answer_json, '$.routing_code') = 'spend_limit_reached')
                         ORDER BY x.rowid DESC LIMIT 1
                     ) AND json_type(c.answer_json, '$.detail.card_id') = 'text'",
                )?;
                let rows = stmt.query_map([], |row| {
                    Ok((
                        (row.get(0)?, row.get(1)?),
                        crate::V1Recorded {
                            body_json: row.get(2)?,
                            answer_json: row.get(3)?,
                        },
                    ))
                })?;
                rows.collect()
            })
            .map_err(err)
    }

    /// Load the model spend checkpoint at startup. A new or restored-empty
    /// store knows neither the catalog answer nor the limits word.
    pub fn model_spend_state(&self) -> RouteStateResult<ModelSpendState> {
        let row = self
            .store
            .with_read(|conn| {
                conn.query_row(
                    "SELECT catalog, owner_module_id, limits, multiple_owners
                     FROM model_spend_state WHERE singleton = 1",
                    [],
                    |row| {
                        Ok((
                            row.get::<_, Option<String>>(0)?,
                            row.get::<_, Option<String>>(1)?,
                            row.get::<_, String>(2)?,
                            row.get::<_, i64>(3)?,
                        ))
                    },
                )
                .optional()
            })
            .map_err(err)?;
        let Some((catalog, owner_module_id, limits, multiple_owners)) = row else {
            return Ok(ModelSpendState::default());
        };
        let catalog = match catalog.as_deref() {
            None => None,
            Some("limits_known") => Some(ModelSpendCatalog::LimitsKnown),
            Some("complete_without_provider") => Some(ModelSpendCatalog::CompleteWithoutProvider),
            Some("legacy") => Some(ModelSpendCatalog::Legacy),
            Some(_) => return Err(err("invalid model spend catalog answer")),
        };
        let limits = match limits.as_str() {
            "unknown" => ModelSpendLimits::Unknown,
            "none" => ModelSpendLimits::None,
            "set" => ModelSpendLimits::Set,
            _ => return Err(err("invalid model spend limits word")),
        };
        let multiple_owners = match multiple_owners {
            0 => false,
            1 => true,
            _ => return Err(err("invalid model spend owner multiplicity")),
        };
        if owner_module_id.as_deref() == Some("")
            || (owner_module_id.is_none() && limits != ModelSpendLimits::Unknown)
        {
            return Err(err("invalid model spend owner identity"));
        }
        Ok(ModelSpendState {
            catalog,
            owner_module_id,
            limits,
            multiple_owners,
        })
    }

    /// Replace the whole checkpoint in a single committed statement. The caller
    /// orders the writes and skips facts it has already confirmed durable.
    pub fn put_model_spend_state(&self, state: &ModelSpendState) -> RouteStateResult<()> {
        let catalog = state.catalog.map(|catalog| match catalog {
            ModelSpendCatalog::LimitsKnown => "limits_known",
            ModelSpendCatalog::CompleteWithoutProvider => "complete_without_provider",
            ModelSpendCatalog::Legacy => "legacy",
        });
        let limits = match state.limits {
            ModelSpendLimits::Unknown => "unknown",
            ModelSpendLimits::None => "none",
            ModelSpendLimits::Set => "set",
        };
        self.store
            .with_conn(|conn| {
                conn.execute(
                    "INSERT INTO model_spend_state
                        (singleton, catalog, owner_module_id, limits, multiple_owners)
                     VALUES (1, ?1, ?2, ?3, ?4)
                     ON CONFLICT(singleton) DO UPDATE SET
                        catalog = excluded.catalog,
                        owner_module_id = excluded.owner_module_id,
                        limits = excluded.limits,
                        multiple_owners = excluded.multiple_owners",
                    params![
                        catalog,
                        state.owner_module_id,
                        limits,
                        state.multiple_owners
                    ],
                )
                .map(|_| ())
            })
            .map_err(err)
    }
}
