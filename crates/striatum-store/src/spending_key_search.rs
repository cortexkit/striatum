use std::{collections::BTreeMap, sync::Arc};

use rusqlite::params;
use serde::{Deserialize, Serialize};
use striatum_core::route_state_store::RouteStateStoreError;

use crate::{
    err, spending_records::expect_changed, AccountTx, ApprovalIssuer, ReleaseExclusion,
    RouteStateResult, SpendingRecords, SpendingRunKey,
};

const FORMAT: i64 = 1;

/// A new token on every write, including creation after retention. Comparing
/// only a counter that resets on creation would let a delayed update match a
/// new search of the same ID.
pub type SearchRevision = [u8; 16];

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KeySearchRecord {
    pub request_fingerprint: String,
    pub card_permitted: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub stated_card_never: bool,
    pub own_limits: BTreeMap<String, u64>,
    pub first_refused: Option<KeySearchRefusal>,
    pub wider_refused: Option<KeySearchRefusal>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_refused: Option<KeySearchRefusal>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub return_expires_at_ms: Option<u64>,
    pub issuer: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub chosen_tier: Option<String>,
    pub source: Option<KeySearchSource>,
    pub outstanding: KeySearchQuestion,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retry_final: Option<Box<KeySearchQuestion>>,
    pub outcome: KeySearchOutcome,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KeySearchRefusal {
    pub credential_id: String,
    pub limit: KeySearchLimit,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KeySearchLimit {
    pub scope: String,
    pub id: Option<String>,
    pub period: String,
    pub limit_nanos: u64,
    pub spent_nanos: u64,
    pub held_nanos: Option<u64>,
    pub resets_at_ms: u64,
    pub reason: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KeySearchSource {
    pub admission_id: String,
    pub conversation_hash: String,
    pub provider: String,
    pub model: String,
    pub tier: String,
    // Keep named decisions as strings. Older readers must reject an unnamed
    // source rather than read a placeholder as a selection decision.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub decision_id: Option<String>,
    pub payer: Option<String>,
    pub project: Option<String>,
    pub payment_class: String,
    pub requested_account: Option<KeySearchRestriction>,
    pub candidates: Option<Vec<KeySearchCandidate>>,
    pub limited_keys: Vec<String>,
    pub baseline: KeySearchPin,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KeySearchRestriction {
    pub account_id: Option<String>,
    pub credential_id: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KeySearchCandidate {
    pub account_id: String,
    pub credential_id: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KeySearchPin {
    pub id: String,
    pub generation: u64,
    pub credential_id: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KeySearchQuestion {
    pub body: KeySearchQuestionBody,
    pub carried_choice: bool,
    /// The last dispatch attempt, independent of subsequent writes to the row.
    pub sent_at_ms: u64,
    /// The input and output rates used for the whole-run price check. Keep
    /// their exact bits outside the wire body so a repeat sends the same ask.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub asked_rate_bits: Option<[u64; 2]>,
    /// A known step price, as opposed to the minimum sent when no price was known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_step_nanos: Option<u64>,
    /// The exact output count used for the step quote, independent of later profile refreshes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub asked_output_bits: Option<u64>,
}

impl KeySearchQuestion {
    pub fn asked_output(&self) -> Option<f64> {
        self.asked_output_bits.map(f64::from_bits)
    }

    fn valid_output(&self) -> bool {
        self.asked_output().is_none_or(|output| {
            self.body.est_covers.is_none() && output.is_finite() && output > 0.0
        })
    }
}

/// The model question's wire fields. No raw params or caller-supplied choice
/// can be serialized here. An absent estimate or card is serialized by omission.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KeySearchQuestionBody {
    pub request_id: String,
    pub kind: KeySearchQuestionKind,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub est_cost_nanos: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_cost_nanos: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub project_id: Option<String>,
    pub credential_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub decision_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hold_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub card: Option<KeySearchCard>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub est_covers: Option<KeySearchEstimateCoverage>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub strict_placement: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run: Option<KeySearchPlacementRun>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KeySearchPlacementRun {
    pub runner: String,
    pub run_id: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum KeySearchQuestionKind {
    Model,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum KeySearchCard {
    Never,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum KeySearchEstimateCoverage {
    Run,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum KeySearchOutcome {
    Outstanding,
    // Keep the final ask for an exact retry. Unlike an unanswered ask, it can
    // be skipped if its placement is no longer available or a limit resets.
    Refused,
    AccountSelectionUnavailable {
        // A reference to the exclusion in the spending records, not another
        // hold or a record of its settlement.
        excluded_hold_id: Option<String>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KeySearchEntry {
    pub revision: SearchRevision,
    pub record: Arc<KeySearchRecord>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KeySearchLoad {
    OutstandingOrClosed(KeySearchEntry),
    // Not equivalent to absence. Do not retry allocation or discard the row.
    Unreadable,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct KeySearches(Arc<BTreeMap<SpendingRunKey, KeySearchLoad>>);

impl KeySearchRecord {
    fn validate(&self) -> bool {
        let body = &self.outstanding.body;
        let own = |refusal: &KeySearchRefusal| {
            refusal.limit.scope == "sign_in"
                && refusal.limit.id.as_deref() == Some(&refusal.credential_id)
        };
        !self.request_fingerprint.is_empty()
            && !self.issuer.is_empty()
            && !body.request_id.is_empty()
            && !body.credential_id.is_empty()
            && (body.strict_placement == Some(true)
                || (self.source.is_some() && body.strict_placement.is_none()))
            && body.hold_id.is_none()
            && (body.est_cost_nanos.is_some()
                || (body.max_cost_nanos.is_none() && body.est_covers.is_none()))
            && self.outstanding.asked_rate_bits.is_none_or(|rates| {
                body.est_covers == Some(KeySearchEstimateCoverage::Run)
                    && rates.into_iter().map(f64::from_bits).all(f64::is_finite)
            })
            && self
                .outstanding
                .first_step_nanos
                .is_none_or(|nanos| body.est_covers.is_none() && body.est_cost_nanos == Some(nanos))
            && self.outstanding.valid_output()
            && (self.card_permitted || body.card == Some(KeySearchCard::Never))
            && !(self.card_permitted && self.stated_card_never)
            && self.first_refused.as_ref().is_none_or(own)
            && self.own_limits.keys().all(|id| !id.is_empty())
            && self
                .wider_refused
                .as_ref()
                .is_none_or(|refusal| !own(refusal))
            && self.source.as_ref().is_none_or(|source| {
                !self.card_permitted && !source.limited_keys.contains(&body.credential_id)
            })
            && self.retry_final.as_ref().is_none_or(|final_question| {
                self.card_permitted
                    && final_question.body.card.is_none()
                    && final_question.body.request_id == body.request_id
                    && final_question.valid_output()
            })
    }
}

impl KeySearches {
    pub(crate) fn load(tx: &AccountTx<'_>) -> RouteStateResult<Self> {
        #[cfg(any(test, feature = "test-support"))]
        if (1..122)
            .contains(&crate::history::version(tx.conn, crate::ROUTE_STATE_NAMESPACE).map_err(err)?)
        {
            // Some replay tests intentionally run today's readers on an unmigrated fixture.
            return Ok(Self::default());
        }
        let mut stmt = tx.conn.prepare(
            "SELECT principal, admission_id, format, revision, body_json FROM spending_key_search",
        ).map_err(err)?;
        let mut rows = stmt.query([]).map_err(err)?;
        let mut searches = BTreeMap::new();
        while let Some(row) = rows.next().map_err(err)? {
            let key = (row.get(0).map_err(err)?, row.get(1).map_err(err)?);
            let format: i64 = row.get(2).map_err(err)?;
            let load = if format == FORMAT {
                let revision = row
                    .get::<_, Vec<u8>>(3)
                    .ok()
                    .and_then(|bytes| bytes.try_into().ok());
                let body = row.get_ref(4).ok().and_then(|value| value.as_str().ok());
                let decoded =
                    body.and_then(|body| serde_json::from_str::<KeySearchRecord>(body).ok());
                match (revision, decoded) {
                    (Some(revision), Some(record)) if record.validate() => {
                        KeySearchLoad::OutstandingOrClosed(KeySearchEntry {
                            revision,
                            record: Arc::new(record),
                        })
                    }
                    _ => KeySearchLoad::Unreadable,
                }
            } else {
                KeySearchLoad::Unreadable
            };
            searches.insert(key, load);
        }
        Ok(Self(Arc::new(searches)))
    }

    pub(crate) fn get(&self, key: &SpendingRunKey) -> Option<&KeySearchLoad> {
        self.0.get(key)
    }

    fn publish(
        &mut self,
        key: &SpendingRunKey,
        revision: SearchRevision,
        record: &KeySearchRecord,
    ) {
        Arc::make_mut(&mut self.0).insert(
            key.clone(),
            KeySearchLoad::OutstandingOrClosed(KeySearchEntry {
                revision,
                record: Arc::new(record.clone()),
            }),
        );
    }

    fn encode(record: &KeySearchRecord) -> RouteStateResult<(SearchRevision, String)> {
        if !record.validate() {
            return Err(RouteStateStoreError::other(
                "invalid spending key search record",
            ));
        }
        let mut revision = [0; 16];
        getrandom::fill(&mut revision).map_err(err)?;
        Ok((revision, serde_json::to_string(record).map_err(err)?))
    }
}

/// A guarded change to one search. A grant removes its search through the
/// admission writer, not through this cancellation operation.
#[derive(Clone, Debug)]
pub enum KeySearchChange {
    Create(Box<KeySearchRecord>),
    CreatePending {
        record: Box<KeySearchRecord>,
        approval: ApprovalIssuer,
    },
    Advance {
        expected: SearchRevision,
        own_limits: BTreeMap<String, u64>,
        first_refused: Option<KeySearchRefusal>,
        wider_refused: Option<KeySearchRefusal>,
        outstanding: KeySearchQuestion,
        retry_final: Option<Box<KeySearchQuestion>>,
    },
    FinishRefused {
        expected: SearchRevision,
        own_limits: BTreeMap<String, u64>,
        first_refused: Option<KeySearchRefusal>,
        wider_refused: Option<KeySearchRefusal>,
        last_refused: Option<KeySearchRefusal>,
    },
    SavePending {
        expected: SearchRevision,
        approval: ApprovalIssuer,
    },
    Close {
        expected: SearchRevision,
        hold_id: Option<String>,
        hold_expires_at_ms: Option<u64>,
    },
    ConfirmReturn {
        expected: SearchRevision,
    },
    Delete {
        expected: SearchRevision,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KeySearchWrite {
    Saved(SearchRevision),
    Deleted,
}

fn stale_search() -> RouteStateStoreError {
    RouteStateStoreError::other("spending key search is no longer at the expected revision")
}

impl KeySearchChange {
    pub fn creates_search(&self) -> bool {
        matches!(self, Self::Create(_) | Self::CreatePending { .. })
    }

    pub fn pending_approval(&self) -> Option<&ApprovalIssuer> {
        match self {
            Self::CreatePending { approval, .. } | Self::SavePending { approval, .. } => {
                Some(approval)
            }
            _ => None,
        }
    }
}

impl SpendingRecords {
    pub fn key_search(&self, key: &SpendingRunKey) -> Option<&KeySearchLoad> {
        self.searches.get(key)
    }

    /// The caller holds the admission turn until the writer confirms commit.
    /// Every other result forbids the send that was waiting on this change.
    pub fn write_key_search(
        &mut self,
        tx: &AccountTx<'_>,
        key: &SpendingRunKey,
        allocator_key: Option<&SpendingRunKey>,
        change: &KeySearchChange,
        now_ms: i64,
    ) -> RouteStateResult<KeySearchWrite> {
        if let KeySearchChange::Create(record) | KeySearchChange::CreatePending { record, .. } =
            change
        {
            let allocator_key = allocator_key.ok_or_else(stale_search)?;
            if self.key_search(key).is_some() || record.outcome != KeySearchOutcome::Outstanding {
                return Err(stale_search());
            }
            if let Some(approval) = change.pending_approval() {
                self.save_search_approval(tx, key, record, approval)?;
            } else if record
                .first_refused
                .as_ref()
                .is_some_and(|first| record.outstanding.body.credential_id == first.credential_id)
            {
                return Err(stale_search());
            }
            let (revision, body) = KeySearches::encode(record)?;
            let count = tx
                .conn
                .execute(
                    "INSERT INTO spending_key_search
                 (principal, admission_id, allocator_principal, allocator_admission_id, format,
                  revision, touched_at_ms, body_json) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
                 ON CONFLICT DO NOTHING",
                    params![
                        key.0,
                        key.1,
                        allocator_key.0,
                        allocator_key.1,
                        FORMAT,
                        revision,
                        now_ms,
                        body
                    ],
                )
                .map_err(err)?;
            if count != 1 {
                return Err(stale_search());
            }
            self.searches.publish(key, revision, record);
            return Ok(KeySearchWrite::Saved(revision));
        }

        let expected = match change {
            KeySearchChange::Create(_) | KeySearchChange::CreatePending { .. } => unreachable!(),
            KeySearchChange::Advance { expected, .. }
            | KeySearchChange::FinishRefused { expected, .. }
            | KeySearchChange::SavePending { expected, .. }
            | KeySearchChange::Close { expected, .. }
            | KeySearchChange::ConfirmReturn { expected }
            | KeySearchChange::Delete { expected } => *expected,
        };
        let Some(KeySearchLoad::OutstandingOrClosed(entry)) = self.key_search(key) else {
            return Err(stale_search());
        };
        if entry.revision != expected {
            return Err(stale_search());
        }
        if matches!(change, KeySearchChange::Delete { .. }) {
            self.remove_key_search(tx, key, expected, true)?;
            return Ok(KeySearchWrite::Deleted);
        }
        let mut record = (*entry.record).clone();
        let keeps_limits = |saved: &BTreeMap<String, u64>, new: &BTreeMap<String, u64>| {
            let now = now_ms.max(0) as u64;
            saved
                .iter()
                .all(|(id, reset)| *reset <= now || new.contains_key(id))
        };
        match change {
            KeySearchChange::Advance {
                own_limits,
                first_refused,
                wider_refused,
                outstanding,
                retry_final,
                ..
            } => {
                if outstanding.body.request_id != record.outstanding.body.request_id
                    || (record.outcome != KeySearchOutcome::Refused
                        && !keeps_limits(&record.own_limits, own_limits))
                    || matches!(
                        record.outcome,
                        KeySearchOutcome::AccountSelectionUnavailable {
                            excluded_hold_id: Some(_)
                        }
                    )
                {
                    return Err(stale_search());
                }
                record.own_limits.clone_from(own_limits);
                record.first_refused.clone_from(first_refused);
                record.wider_refused.clone_from(wider_refused);
                record.outstanding.clone_from(outstanding);
                record.retry_final.clone_from(retry_final);
                record.last_refused = None;
                record.return_expires_at_ms = None;
                record.outcome = KeySearchOutcome::Outstanding;
            }
            KeySearchChange::FinishRefused {
                own_limits,
                first_refused,
                wider_refused,
                last_refused,
                ..
            } => {
                if record.outcome != KeySearchOutcome::Outstanding
                    || !keeps_limits(&record.own_limits, own_limits)
                {
                    return Err(stale_search());
                }
                record.own_limits.clone_from(own_limits);
                record.first_refused.clone_from(first_refused);
                record.wider_refused.clone_from(wider_refused);
                record.last_refused.clone_from(last_refused);
                // Another retry of an own-limit refusal starts at the same final
                // question, even though the last question in this sweep was not final.
                if let Some(question) = record.retry_final.take() {
                    if wider_refused.is_none() {
                        record.outstanding = *question;
                        record.last_refused.clone_from(first_refused);
                    }
                }
                record.outcome = KeySearchOutcome::Refused;
            }
            KeySearchChange::SavePending { approval, .. } => {
                if record.outcome != KeySearchOutcome::Outstanding {
                    return Err(stale_search());
                }
                self.save_search_approval(tx, key, &record, approval)?;
                record.issuer.clone_from(&approval.key.issuer);
            }
            KeySearchChange::Close {
                hold_id,
                hold_expires_at_ms,
                ..
            } => {
                if record.outcome != KeySearchOutcome::Outstanding {
                    return Err(stale_search());
                }
                if let Some(hold_id) = hold_id {
                    let exclusion = ReleaseExclusion {
                        issuer: record.issuer.clone(),
                        hold_id: hold_id.clone(),
                        principal: key.0.clone(),
                        request_id: record.outstanding.body.request_id.clone(),
                        admission_id: key.1.clone(),
                        written_at_ms: now_ms,
                        retain_until_ms: hold_expires_at_ms
                            .map_or(0, |expiry| i64::try_from(expiry).unwrap_or(i64::MAX))
                            .max(now_ms.saturating_add(30 * 60_000)),
                    };
                    if !self.exclude_release(tx, &exclusion)?
                        && self
                            .exclusions()
                            .get(&(exclusion.issuer.clone(), hold_id.clone()))
                            .is_none_or(|prior| {
                                prior.principal != exclusion.principal
                                    || prior.request_id != exclusion.request_id
                                    || prior.admission_id != exclusion.admission_id
                            })
                    {
                        return Err(stale_search());
                    }
                }
                record.outcome = KeySearchOutcome::AccountSelectionUnavailable {
                    excluded_hold_id: hold_id.clone(),
                };
                record.return_expires_at_ms = hold_expires_at_ms.filter(|expiry| *expiry != 0);
            }
            KeySearchChange::ConfirmReturn { .. } => {
                if !matches!(
                    record.outcome,
                    KeySearchOutcome::AccountSelectionUnavailable {
                        excluded_hold_id: Some(_)
                    }
                ) {
                    return Err(stale_search());
                }
                record.outcome = KeySearchOutcome::AccountSelectionUnavailable {
                    excluded_hold_id: None,
                };
                record.return_expires_at_ms = None;
            }
            KeySearchChange::Create(_)
            | KeySearchChange::CreatePending { .. }
            | KeySearchChange::Delete { .. } => unreachable!(),
        }

        let (revision, body) = KeySearches::encode(&record)?;
        expect_changed(tx.conn.execute(
            "UPDATE spending_key_search SET revision = ?5, touched_at_ms = max(touched_at_ms, ?6), body_json = ?7
             WHERE principal = ?1 AND admission_id = ?2 AND format = ?3 AND revision = ?4",
            params![key.0, key.1, FORMAT, expected, revision, now_ms, body],
        ))?;
        self.searches.publish(key, revision, &record);
        Ok(KeySearchWrite::Saved(revision))
    }

    fn save_search_approval(
        &mut self,
        tx: &AccountTx<'_>,
        key: &SpendingRunKey,
        record: &KeySearchRecord,
        approval: &ApprovalIssuer,
    ) -> RouteStateResult<()> {
        if approval.key.issuer != record.issuer
            || approval.key.principal != key.0
            || approval.key.admission_id != key.1
            || approval.spending_request_id.as_deref() != Some(&record.outstanding.body.request_id)
            || approval.resolved
            || record.outstanding.body.card.is_some()
        {
            return Err(stale_search());
        }
        self.save_approval_issuer(tx, approval).map(|_| ())
    }

    /// An excluded hold of a closed search was never granted to anyone, so no
    /// subsequent step can extend it. Retrying its return at its issuer is
    /// safe; the exclusion records identity, not confirmation of the return.
    pub fn key_search_return(&self, key: &SpendingRunKey) -> Option<&ReleaseExclusion> {
        let KeySearchLoad::OutstandingOrClosed(entry) = self.key_search(key)? else {
            return None;
        };
        let KeySearchOutcome::AccountSelectionUnavailable {
            excluded_hold_id: Some(id),
        } = &entry.record.outcome
        else {
            return None;
        };
        self.exclusions()
            .get(&(entry.record.issuer.clone(), id.clone()))
            .filter(|row| {
                row.principal == key.0 && row.request_id == entry.record.outstanding.body.request_id
            })
    }

    pub fn remove_key_search_for_grant(
        &mut self,
        tx: &AccountTx<'_>,
        key: &SpendingRunKey,
        expected: SearchRevision,
        credential_id: &str,
    ) -> RouteStateResult<()> {
        match self.key_search(key) {
            Some(KeySearchLoad::OutstandingOrClosed(entry))
                if entry.record.outcome == KeySearchOutcome::Outstanding
                    && entry.revision == expected
                    && entry.record.outstanding.body.credential_id == credential_id =>
            {
                self.remove_key_search(tx, key, expected, false)
            }
            _ => Err(stale_search()),
        }
    }

    fn remove_key_search(
        &mut self,
        tx: &AccountTx<'_>,
        key: &SpendingRunKey,
        expected: SearchRevision,
        protect_open_cards: bool,
    ) -> RouteStateResult<()> {
        let rows = tx
            .conn
            .execute(
                "DELETE FROM spending_key_search
             WHERE principal = ?1 AND admission_id = ?2 AND format = ?3 AND revision = ?4
             AND (NOT ?5 OR NOT EXISTS (
                 SELECT 1 FROM spending_approval_issuer
                 WHERE principal = ?1 AND admission_id = ?2 AND resolved = 0
             ))",
                params![key.0, key.1, FORMAT, expected, protect_open_cards],
            )
            .map_err(err)?;
        if rows != 1 {
            return Err(stale_search());
        }
        Arc::make_mut(&mut self.searches.0).remove(key);
        Ok(())
    }

    pub fn prune_key_searches(
        &mut self,
        tx: &AccountTx<'_>,
        before: i64,
        limit: usize,
    ) -> RouteStateResult<usize> {
        let mut stmt = tx.conn.prepare(
            "SELECT principal, admission_id FROM spending_key_search AS search
             WHERE touched_at_ms < ?1 AND format = ?2 AND NOT EXISTS (
                 SELECT 1 FROM spending_approval_issuer AS approval WHERE resolved = 0
                 AND approval.principal = search.principal AND approval.admission_id = search.admission_id
             ) ORDER BY touched_at_ms, principal, admission_id",
        ).map_err(err)?;
        let mut rows = stmt.query(params![before, FORMAT]).map_err(err)?;
        let mut candidates = Vec::new();
        while candidates.len() < limit {
            let Some(row) = rows.next().map_err(err)? else {
                break;
            };
            let key = (row.get(0).map_err(err)?, row.get(1).map_err(err)?);
            if let Some(KeySearchLoad::OutstandingOrClosed(entry)) = self.key_search(&key) {
                candidates.push((key, entry.revision));
            }
        }
        drop(rows);
        for (key, revision) in &candidates {
            self.remove_key_search(tx, key, *revision, true)?;
        }
        Ok(candidates.len())
    }
}
