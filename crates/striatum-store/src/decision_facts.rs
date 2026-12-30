//! What requests after a selection act on, kept with the binding they name.
//!
//! A selection leaves a ledger row and a binding. The ledger is history: it may
//! be pruned after days and a backup leaves it out, while the binding lives as
//! long as anything can name it. So everything that a later request acts on is
//! in the binding row. Account requests that allow a ledger-only decision use
//! the ledger's copy of its requirements instead when the binding is gone.
//!
//! One thing stays there: the login that served the decision. It changes after
//! the selection, with every admission, so it isn't one of the facts that are
//! written once. Without the ledger row that login isn't known: a selection
//! that follows the decision judges its service level without it. And when the
//! decision was let through a block to test whether the block is over, a report
//! that names a login doesn't settle that test.

use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::Value;
use striatum_core::accounts::AllowedAccountClass;
use striatum_core::route_state_store::ChosenBy;
use striatum_core::RouteStateResult;

use super::routing_v1::{binding_from_row, BINDING_COLUMNS};
use super::{err, SqliteRouteStateStore, V1Decision, NAMED_MODEL_EXPLANATION};

/// What requests after a selection act on. Written once, with the binding.
/// Unknown members are ignored, so that an older version can read a newer row.
/// That doesn't hold for a new value of a known member: see [`DecisionKind`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DecisionFacts {
    pub kind: DecisionKind,
    pub chosen_by: ChosenBy,
    /// The service level and the logins that may serve it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub service_tier: Option<BoundServiceTier>,
    /// The runner serves the model without a login, so there is no account to
    /// admit.
    #[serde(default)]
    pub login_not_required: bool,
    /// What the selection may charge, whether or not its answer echoed it.
    #[serde(
        default,
        deserialize_with = "CostRestriction::deserialize_present",
        skip_serializing_if = "Option::is_none"
    )]
    pub cost_restriction: Option<CostRestriction>,
    /// The share of each account's week that a person keeps for their own chats
    /// (`keep_free_percent`) holds for this work. How large it is, the settings
    /// say at each account request. Absent, and so false, in older rows.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub respects_keep_free: bool,
    /// The selection did not authorize a payable account: either the project's
    /// delegated-provider rule limited payment, or a busy plan seat needed a
    /// no-charge spare.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub project_nonpayable: bool,
    /// A busy plan, not project settings, limited what the spare may charge.
    /// Enforcement still uses `project_nonpayable`, including on older readers.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub panel_spare_nonpayable: bool,
    /// The longest wait, in seconds, that the selection allowed for an account.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hold_wait_max_s: Option<u64>,
    /// The estimate from the answer's price, for the spending question.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub estimated_task_usd: Option<f64>,
    /// Whom a usage report is counted for.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task: Option<TaskAttribution>,
}

pub const COST_RESTRICTION_MEMBER: &str = "cost_restriction";
pub const PROJECT_NONPAYABLE_MEMBER: &str = "project_nonpayable";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CostRestriction {
    NothingExtra,
}

impl CostRestriction {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::NothingExtra => "nothing_extra",
        }
    }

    pub fn deserialize_present<'de, D>(deserializer: D) -> Result<Option<Self>, D::Error>
    where
        D: Deserializer<'de>,
    {
        // The default applies only to a missing member. Explicit null is invalid.
        Self::deserialize(deserializer).map(Some)
    }
}

impl Serialize for CostRestriction {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for CostRestriction {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = String::deserialize(deserializer)?;
        let restriction = Self::NothingExtra;
        if value == restriction.as_str() {
            Ok(restriction)
        } else {
            Err(serde::de::Error::custom("unknown stored cost restriction"))
        }
    }
}

/// A version that doesn't know a value can't read the facts that have it, and
/// refuses every request on that decision as a store failure. Whoever adds a
/// value here therefore first ships a version that reads it and never writes it,
/// and writes it only once no older version can open the store again.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DecisionKind {
    Model,
    /// A media or search engine. Its reports must name the same kind of work,
    /// which is unknown only for an older row whose ledger row is gone.
    Engine {
        work: Option<String>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BoundServiceTier {
    pub tier: String,
    /// Empty when they aren't known, as for an older decision whose ledger row
    /// is gone: its answer names the level only. No login can then be shown to
    /// serve a level other than Standard, so such a request is refused and its
    /// caller selects again.
    pub logins: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskAttribution {
    pub task_id: String,
    pub workload: String,
}

impl DecisionFacts {
    fn checked(self) -> rusqlite::Result<Self> {
        if self.cost_restriction.is_some() && self.login_not_required {
            return Err(unreadable(serde::de::Error::custom(
                "a decision with a cost restriction must require a login",
            )));
        }
        Ok(self)
    }

    pub fn is_engine(&self) -> bool {
        matches!(self.kind, DecisionKind::Engine { .. })
    }

    /// The kind of work of an engine decision, such as `transcribe`.
    pub fn engine_work(&self) -> Option<&str> {
        match &self.kind {
            DecisionKind::Model => None,
            DecisionKind::Engine { work } => work.as_deref(),
        }
    }
}

/// A binding with its facts, read together.
#[derive(Debug, Clone, PartialEq)]
pub struct BoundDecision {
    pub binding: V1Decision,
    pub facts: DecisionFacts,
}

/// A selection from before decisions were bound to their caller. Only the
/// ledger has it, so it ends with its ledger row.
#[derive(Debug, Clone, PartialEq)]
pub struct UnboundDecision {
    pub consumer: String,
    pub allowed_account_class: AllowedAccountClass,
    pub facts: DecisionFacts,
    /// The selection writer recorded model provenance together with a binding.
    pub recorded_with_binding: bool,
}

/// The part of a ledger row that says what a decision without facts allows.
struct LedgerFacts {
    target_agent: String,
    allowed_account_class: String,
    facts: DecisionFacts,
    recorded_with_binding: bool,
}

impl SqliteRouteStateStore {
    /// The binding of `decision_id` with its facts, whoever selected it. Callers
    /// check the principal or runner themselves so a refusal never says which
    /// it was. Read on a pooled reader: account requests call this before
    /// queuing their writer command, and the writer connection is held for
    /// whole batches.
    pub fn bound_decision(&self, decision_id: &str) -> RouteStateResult<Option<BoundDecision>> {
        self.store
            .with_read(|c: &Connection| {
                let row = c
                    .query_row(
                        &format!(
                            "SELECT {BINDING_COLUMNS}, facts_json,
                                    CASE WHEN facts_json IS NULL THEN selection_json END
                             FROM routing_v1_decision WHERE decision_id = ?1"
                        ),
                        params![decision_id],
                        |row| {
                            Ok((
                                binding_from_row(row)?,
                                row.get::<_, Option<String>>(12)?,
                                row.get::<_, Option<String>>(13)?,
                            ))
                        },
                    )
                    .optional()?;
                let Some((binding, facts, answer)) = row else {
                    return Ok(None);
                };
                let facts = match facts {
                    Some(facts) => serde_json::from_str(&facts).map_err(unreadable)?,
                    None => facts_of_older_decision(c, decision_id, answer.as_deref())?,
                };
                Ok(Some(BoundDecision {
                    binding,
                    facts: facts.checked()?,
                }))
            })
            .map_err(err)
    }

    /// A decision that only the ledger has. Read on a pooled reader like
    /// [`Self::bound_decision`].
    pub fn unbound_decision(&self, decision_id: &str) -> RouteStateResult<Option<UnboundDecision>> {
        self.store
            .with_read(|c: &Connection| ledger_facts(c, decision_id, None))
            .map_err(err)?
            .map(|ledger| {
                Ok(UnboundDecision {
                    consumer: ledger.target_agent,
                    allowed_account_class: AllowedAccountClass::parse(
                        &ledger.allowed_account_class,
                    )
                    .map_err(err)?,
                    facts: ledger.facts,
                    recorded_with_binding: ledger.recorded_with_binding,
                })
            })
            .transpose()
    }
}

/// The facts of a binding that an older version wrote, from the ledger and the
/// stored answer. Without a ledger row only what the answer says is known.
///
/// This can go once no binding without facts is left: one version after those
/// from before migration 113 have ended.
fn facts_of_older_decision(
    c: &Connection,
    decision_id: &str,
    answer: Option<&str>,
) -> rusqlite::Result<DecisionFacts> {
    let answer: Value = answer
        .map(serde_json::from_str)
        .transpose()
        .map_err(unreadable)?
        .unwrap_or_default();
    Ok(match ledger_facts(c, decision_id, Some(&answer))? {
        Some(ledger) => ledger.facts,
        None => DecisionFacts {
            kind: if names_engine(&answer) {
                DecisionKind::Engine { work: None }
            } else {
                DecisionKind::Model
            },
            chosen_by: ChosenBy::Routing,
            service_tier: answer["service_tier_chosen"]
                .as_str()
                .map(|tier| BoundServiceTier {
                    tier: tier.to_owned(),
                    logins: Vec::new(),
                }),
            login_not_required: false,
            cost_restriction: None,
            respects_keep_free: false,
            project_nonpayable: false,
            panel_spare_nonpayable: false,
            hold_wait_max_s: None,
            estimated_task_usd: estimated_task_usd(&answer),
            task: None,
        },
    })
}

fn names_engine(answer: &Value) -> bool {
    answer["engine"].is_object()
}

/// The price of one task, which only a model's answer gives. An engine's price
/// is for another unit and answers no spending question.
fn estimated_task_usd(answer: &Value) -> Option<f64> {
    if names_engine(answer) {
        return None;
    }
    answer["price"]["estimated_task_usd"].as_f64()
}

fn ledger_facts(
    c: &Connection,
    decision_id: &str,
    answer: Option<&Value>,
) -> rusqlite::Result<Option<LedgerFacts>> {
    c.query_row(
        "SELECT decision_kind, target_agent, allowed_account_class, requirements_json,
                explanation_json, service_tier_chosen, service_tier_accounts_json, task_id,
                COALESCE(consumer, selected_workload, target_agent)
         FROM model_route_decisions WHERE id = ?1",
        params![decision_id],
        |row| {
            let requirements: Value =
                serde_json::from_str(&row.get::<_, String>(3)?).map_err(unreadable)?;
            let explanation: Value = row
                .get::<_, Option<String>>(4)?
                .and_then(|text| serde_json::from_str(&text).ok())
                .unwrap_or_default();
            let service_tier = row
                .get::<_, Option<String>>(5)?
                .map(|tier| {
                    serde_json::from_str(&row.get::<_, String>(6)?)
                        .map(|logins| BoundServiceTier { tier, logins })
                        .map_err(unreadable)
                })
                .transpose()?;
            let task = match row.get::<_, Option<String>>(7)? {
                Some(task_id) => Some(TaskAttribution {
                    task_id,
                    workload: row.get(8)?,
                }),
                None => None,
            };
            let engine = row.get::<_, String>(0)? == "engine" || answer.is_some_and(names_engine);
            Ok(LedgerFacts {
                target_agent: row.get(1)?,
                allowed_account_class: row.get(2)?,
                recorded_with_binding: !engine
                    && requirements
                        .get(crate::decision_ledger::MODEL_CHOSEN_BY)
                        .is_some(),
                facts: DecisionFacts {
                    kind: if engine {
                        DecisionKind::Engine {
                            work: requirements["kind"].as_str().map(str::to_owned),
                        }
                    } else {
                        DecisionKind::Model
                    },
                    // The line doesn't tell a request's model from one that the
                    // settings or a panel named. Requests treat them alike.
                    chosen_by: if explanation[0]
                        .as_str()
                        .is_some_and(|line| line.starts_with(NAMED_MODEL_EXPLANATION))
                    {
                        ChosenBy::Request
                    } else {
                        ChosenBy::Routing
                    },
                    service_tier,
                    login_not_required: requirements["login_not_required"] == true,
                    cost_restriction: requirements
                        .get(COST_RESTRICTION_MEMBER)
                        .map(CostRestriction::deserialize)
                        .transpose()
                        .map_err(unreadable)?,
                    respects_keep_free: false,
                    project_nonpayable: requirements[PROJECT_NONPAYABLE_MEMBER] == true,
                    panel_spare_nonpayable: false,
                    hold_wait_max_s: requirements["hold_wait_max_s"].as_u64(),
                    estimated_task_usd: answer.and_then(estimated_task_usd),
                    task,
                }
                .checked()?,
            })
        },
    )
    .optional()
}

/// Stored JSON that doesn't parse, as the store error a failed read is.
fn unreadable(error: serde_json::Error) -> rusqlite::Error {
    rusqlite::Error::FromSqlConversionFailure(0, rusqlite::types::Type::Text, Box::new(error))
}

#[cfg(any(test, feature = "test-support"))]
impl SqliteRouteStateStore {
    /// Give an existing decision another service level, in every place that
    /// holds one, so a test can bind a level that no selection would choose.
    pub fn record_service_tier(
        &self,
        decision_id: &str,
        tier: &str,
        logins: &[String],
    ) -> RouteStateResult<()> {
        let logins = serde_json::to_string(logins).map_err(err)?;
        self.store
            .with_conn(|c: &Connection| {
                c.execute(
                    "UPDATE model_route_decisions SET service_tier_chosen=?2,
                     service_tier_accounts_json=?3 WHERE id=?1",
                    params![decision_id, tier, logins],
                )?;
                c.execute(
                    "UPDATE routing_v1_decision SET facts_json=json_set(facts_json,
                       '$.service_tier', json_object('tier', ?2, 'logins', json(?3)))
                     WHERE decision_id=?1 AND facts_json IS NOT NULL",
                    params![decision_id, tier, logins],
                )
                .map(|_| ())
            })
            .map_err(err)
    }

    /// The level that later requests are held to, with its logins.
    pub fn decision_service_tier(
        &self,
        decision_id: &str,
    ) -> RouteStateResult<Option<(String, Vec<String>)>> {
        let facts = match self.bound_decision(decision_id)? {
            Some(decision) => Some(decision.facts),
            None => self
                .unbound_decision(decision_id)?
                .map(|decision| decision.facts),
        };
        Ok(facts
            .and_then(|facts| facts.service_tier)
            .map(|bound| (bound.tier, bound.logins)))
    }

    /// Make a decision look as an older version left it: no facts beside the
    /// binding and no mark in the ledger row, which is kept otherwise.
    pub fn forget_decision_facts_for_test(&self, decision_id: &str) -> RouteStateResult<()> {
        self.store
            .with_conn(|c: &Connection| {
                c.execute(
                    "UPDATE routing_v1_decision SET facts_json=NULL WHERE decision_id=?1",
                    [decision_id],
                )?;
                c.execute(
                    "UPDATE model_route_decisions SET requirements_json=
                       json_remove(requirements_json,'$.model_chosen_by') WHERE id=?1",
                    [decision_id],
                )
                .map(|_| ())
            })
            .map_err(err)
    }

    /// Prune a decision's ledger row, as retention or a restore does.
    pub fn forget_ledger_row_for_test(&self, decision_id: &str) -> RouteStateResult<()> {
        self.store
            .with_conn(|c: &Connection| {
                let deleted = c.execute(
                    "DELETE FROM model_route_decisions WHERE id=?1",
                    [decision_id],
                )?;
                assert_eq!(deleted, 1, "no ledger row of {decision_id}");
                Ok(())
            })
            .map_err(err)
    }
}

#[cfg(test)]
#[path = "decision_facts_tests.rs"]
mod tests;
