//! Full and compact scoring detail in the route-decision ledger.
//!
//! A selection records the scorer's whole view: every catalog candidate with
//! its quality inputs (about 190 KB of JSON on a live install), every
//! capacity's quota pressure (about 20 KB) and the models the task's policy
//! excluded (about 8 KB). Most readers of a decision need none of it, so the
//! row itself is compact from the insert on, and the full values go into its
//! last column, `detail_z`, which only `get_decision_with_detail` selects.
//!
//! `detail_z` is zlib over one JSON object with the members `score`, `quota`
//! and `workload_exclusions`. Each is the full recorded value, and is present
//! only when the row's own column holds less than that. A decision with nothing
//! to leave out has no `detail_z`.
//!
//! The compact `score_json` keeps every member of the full one except the
//! candidate list, which it narrows to the picked route, the routes that also
//! cleared the quality gate (`alsoAdequate`) and, for a panel decision (one
//! that picks several models at once), the route keys its `explanation_json`
//! lists under `members`. So the
//! paths readers use resolve on every row: `alsoAdequate`, the
//! picked route's `metrics` (its fit), `objective` (cost, quota, selection
//! cost and `taskPricing` with its `valueMultiplier`), `adequacy` and
//! `pricingMode`. `candidatesOmitted` counts the candidates it dropped. The
//! compact `quota_signal_json` keeps the summary header (state, availability,
//! refresh time) and replaces the per-capacity `signals` list with
//! `signalsOmitted`, its length. `requirements_json` loses only its
//! `workload_exclusions` member.
//!
//! After the full-detail window the retention pass clears `detail_z` and stamps
//! `detail_stripped_at`; the compact columns stay as they are. Rows written
//! before `detail_z` existed hold the full JSON in the text columns. Retention
//! rewrites those to the compact form in place, or moves their detail into
//! `detail_z` when they are in the sample.
//!
//! That sample is deterministic and keeps full detail for the whole decision
//! window, so offline calibration can replay it: a decision is in the sample
//! when the FNV-1a 64-bit hash of its id's UTF-8 bytes is a multiple of the
//! configured `one_in`. An offline reader finds the rows that still have their
//! full detail by `detail_stripped_at IS NULL`, and can recompute membership
//! from the id alone.

use std::collections::{BTreeMap, BTreeSet};

use rusqlite::{params, Connection, OptionalExtension, Transaction};
use serde::{Deserialize, Serialize};
use serde_json::{value::RawValue, Value};
use striatum_core::RouteStateResult;

use super::{err, DecisionExplainRow, SqliteRouteStateStore};

/// The zlib level of a stored detail. On a large test decision (release build,
/// `measure_detail_compression`), splitting and compressing took a median of
/// 1.2 ms at level 1, 1.5 ms at level 2 and 1.7 ms at level 6, for 11.6, 8.6
/// and 7.4 KB. Level 2 is the lowest that comes within a quarter of level 6.
const DETAIL_LEVEL: u8 = 2;

/// The most JSON one detail may hold. A real one is about 220 KB; the bound
/// keeps a damaged blob from filling memory when it is read. A larger decision
/// is stored uncompressed, because its detail couldn't be read back.
const MAX_DETAIL_BYTES: usize = 32 * 1024 * 1024;

const EXCLUSIONS_MEMBER: &str = "workload_exclusions";

/// What `detail_z` holds once decompressed. The members are the recorded JSON
/// texts themselves, so a number reads back with the digits it was written with.
#[derive(Default, Serialize, Deserialize)]
struct Detail<'a> {
    #[serde(borrow, default, skip_serializing_if = "Option::is_none")]
    score: Option<&'a RawValue>,
    #[serde(borrow, default, skip_serializing_if = "Option::is_none")]
    quota: Option<&'a RawValue>,
    #[serde(borrow, default, skip_serializing_if = "Option::is_none")]
    workload_exclusions: Option<&'a RawValue>,
}

/// The columns a decision's scoring is stored in.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct StoredScoring {
    pub(super) requirements_json: String,
    pub(super) score_json: String,
    pub(super) quota_signal_json: Option<String>,
    pub(super) detail_z: Option<Vec<u8>>,
}

/// A decision's scoring as it was recorded, before anything is left out.
#[derive(Clone, Copy)]
pub(super) struct FullScoring<'a> {
    pub(super) requirements_json: &'a str,
    pub(super) score_json: &'a str,
    pub(super) quota_signal_json: Option<&'a str>,
    pub(super) selected_route_key: Option<&'a str>,
    pub(super) explanation_json: Option<&'a str>,
}

/// Split a full decision into its compact columns and the compressed detail.
/// This parses and compresses a few hundred kilobytes, so an insert calls it
/// before it takes the writer connection.
pub(super) fn split_detail(full: FullScoring<'_>) -> StoredScoring {
    split_detail_at_level(full, DETAIL_LEVEL)
}

fn split_detail_at_level(full: FullScoring<'_>, level: u8) -> StoredScoring {
    let score = compact_score_json(
        full.score_json,
        full.selected_route_key,
        full.explanation_json,
    );
    let quota = full.quota_signal_json.map(compact_quota_signal_json);
    let requirements = without_exclusions(full.requirements_json);
    // A compact text equal to the recorded one left nothing out.
    let left_out = |recorded: &str, compact: &str| recorded != compact;
    let detail = Detail {
        score: raw_json(full.score_json).filter(|_| left_out(full.score_json, &score)),
        quota: full
            .quota_signal_json
            .zip(quota.as_deref())
            .filter(|(recorded, compact)| left_out(recorded, compact))
            .and_then(|(recorded, _)| raw_json(recorded)),
        workload_exclusions: requirements.as_ref().map(|(_, exclusions)| *exclusions),
    };
    let nothing_left_out =
        detail.score.is_none() && detail.quota.is_none() && detail.workload_exclusions.is_none();
    let json = (!nothing_left_out)
        .then(|| serde_json::to_vec(&detail).ok())
        .flatten()
        .filter(|json| json.len() <= MAX_DETAIL_BYTES);
    let Some(json) = json else {
        return StoredScoring {
            requirements_json: full.requirements_json.to_owned(),
            score_json: full.score_json.to_owned(),
            quota_signal_json: full.quota_signal_json.map(str::to_owned),
            detail_z: None,
        };
    };
    StoredScoring {
        requirements_json: requirements.map_or_else(
            || full.requirements_json.to_owned(),
            |(requirements, _)| requirements,
        ),
        score_json: score,
        quota_signal_json: quota,
        detail_z: Some(miniz_oxide::deflate::compress_to_vec_zlib(&json, level)),
    }
}

fn raw_json(text: &str) -> Option<&RawValue> {
    serde_json::from_str(text).ok()
}

/// The requirements without their exclusion list, and that list. `None` when
/// they have none.
fn without_exclusions(requirements_json: &str) -> Option<(String, &RawValue)> {
    // Most requirements name no exclusion; don't parse those.
    if !requirements_json.contains(EXCLUSIONS_MEMBER) {
        return None;
    }
    let mut members: BTreeMap<String, &RawValue> = serde_json::from_str(requirements_json).ok()?;
    let exclusions = members
        .remove(EXCLUSIONS_MEMBER)
        .filter(|list| list.get().starts_with('['))?;
    Some((serde_json::to_string(&members).ok()?, exclusions))
}

/// Put the full values from `detail_z` back into a compact row. On an error the
/// row is unchanged.
pub(super) fn restore_detail(row: &mut DecisionExplainRow, detail_z: &[u8]) -> Result<(), String> {
    let json = miniz_oxide::inflate::decompress_to_vec_zlib_with_limit(detail_z, MAX_DETAIL_BYTES)
        .map_err(|error| error.to_string())?;
    let detail: Detail<'_> = serde_json::from_slice(&json).map_err(|error| error.to_string())?;
    // The one step below that can fail comes first, so a failure leaves the
    // whole row compact.
    if let Some(exclusions) = detail.workload_exclusions {
        let mut members: BTreeMap<String, &RawValue> =
            serde_json::from_str(&row.requirements_json).map_err(|error| error.to_string())?;
        members.insert(EXCLUSIONS_MEMBER.into(), exclusions);
        let requirements = serde_json::to_string(&members).map_err(|error| error.to_string())?;
        row.requirements_json = requirements;
    }
    if let Some(score) = detail.score {
        row.score_json = score.get().to_owned();
    }
    if let Some(quota) = detail.quota {
        row.quota_signal_json = Some(quota.get().to_owned());
    }
    Ok(())
}

/// FNV-1a 64-bit hash of `decision_id`'s UTF-8 bytes. Stable across builds and
/// platforms, so an offline replay can recompute sample membership.
pub fn decision_id_hash(decision_id: &str) -> u64 {
    const OFFSET_BASIS: u64 = 0xcbf2_9ce4_8422_2325;
    const PRIME: u64 = 0x0000_0100_0000_01b3;
    decision_id.bytes().fold(OFFSET_BASIS, |hash, byte| {
        (hash ^ u64::from(byte)).wrapping_mul(PRIME)
    })
}

/// Whether `decision_id` belongs to the 1-in-`one_in` full-detail sample.
/// Zero disables the sample; one keeps every decision at full detail.
pub fn in_full_detail_sample(decision_id: &str, one_in: u64) -> bool {
    one_in != 0 && decision_id_hash(decision_id) % one_in == 0
}

/// The compact form of a decision's `score_json`. `selected_route_key` and
/// the panel members named in `explanation_json` keep their candidate rows,
/// as do the routes listed in the score's own `alsoAdequate`. A payload that
/// is not a JSON object with a `candidates` array is returned unchanged.
pub fn compact_score_json(
    score_json: &str,
    selected_route_key: Option<&str>,
    explanation_json: Option<&str>,
) -> String {
    let Ok(Value::Object(mut score)) = serde_json::from_str::<Value>(score_json) else {
        return score_json.to_owned();
    };
    let Some(Value::Array(candidates)) = score.remove("candidates") else {
        return score_json.to_owned();
    };
    let mut kept_routes: BTreeSet<String> =
        selected_route_key.map(str::to_owned).into_iter().collect();
    let route_list = |value: Option<&Value>| -> Vec<String> {
        value
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .map(str::to_owned)
            .collect()
    };
    kept_routes.extend(route_list(score.get("alsoAdequate")));
    if let Some(explanation) =
        explanation_json.and_then(|raw| serde_json::from_str::<Value>(raw).ok())
    {
        kept_routes.extend(route_list(explanation.get("members")));
    }
    let total = candidates.len();
    let kept: Vec<Value> = candidates
        .into_iter()
        .filter(|candidate| {
            candidate
                .get("routeKey")
                .and_then(Value::as_str)
                .is_some_and(|route| kept_routes.contains(route))
        })
        .collect();
    score.insert("candidatesOmitted".into(), Value::from(total - kept.len()));
    score.insert("candidates".into(), Value::Array(kept));
    serde_json::to_string(&Value::Object(score)).unwrap_or_else(|_| score_json.to_owned())
}

/// The compact form of a decision's `quota_signal_json`: the summary header
/// without the per-capacity `signals` list. A payload without that list is
/// returned unchanged.
pub fn compact_quota_signal_json(quota_signal_json: &str) -> String {
    let Ok(Value::Object(mut summary)) = serde_json::from_str::<Value>(quota_signal_json) else {
        return quota_signal_json.to_owned();
    };
    let Some(Value::Array(signals)) = summary.remove("signals") else {
        return quota_signal_json.to_owned();
    };
    summary.insert("signalsOmitted".into(), Value::from(signals.len()));
    serde_json::to_string(&Value::Object(summary)).unwrap_or_else(|_| quota_signal_json.to_owned())
}

/// What one compaction batch did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DetailStripBatch {
    /// Decisions the scan walked past, compacted or not.
    pub examined: usize,
    /// Decisions whose full detail was dropped.
    pub stripped: usize,
    /// Decisions left at full detail because they are in the sample.
    pub sampled: usize,
}

impl SqliteRouteStateStore {
    /// Drop the full scoring detail of at most `limit` decisions created before
    /// `created_before` (Unix milliseconds), oldest first, continuing from
    /// where the previous batch stopped. Decisions in the 1-in-`sample_one_in`
    /// sample keep it; one that still holds it as plain JSON gets it compressed.
    /// A row already without its detail (a
    /// continuation copies its predecessor's columns) is left as it is. The
    /// batch runs in one write transaction, which holds the writer from its
    /// first read.
    pub fn strip_decision_detail(
        &self,
        created_before: i64,
        sample_one_in: u64,
        limit: usize,
        now_ms: i64,
    ) -> RouteStateResult<DetailStripBatch> {
        if limit == 0 {
            return Ok(DetailStripBatch::default());
        }
        self.store
            .with_conn(|conn: &Connection| {
                let tx = crate::write_transaction(conn)?;
                let batch = strip_batch(&tx, created_before, sample_one_in, limit, now_ms)?;
                tx.commit()?;
                Ok(batch)
            })
            .map_err(err)
    }
}

fn strip_batch(
    tx: &Transaction<'_>,
    created_before: i64,
    sample_one_in: u64,
    limit: usize,
    now_ms: i64,
) -> rusqlite::Result<DetailStripBatch> {
    let (cursor_at, cursor_id): (i64, String) = tx
        .query_row(
            "SELECT created_at, decision_id FROM model_route_decision_detail_cursor \
             WHERE singleton = 1",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?
        .unwrap_or((i64::MIN, String::new()));
    // The created_at index bounds the walk; the id breaks ties so two
    // decisions recorded in the same millisecond are each visited once.
    let due: Vec<(String, i64)> = {
        let mut statement = tx.prepare(
            "SELECT id, created_at FROM model_route_decisions \
               INDEXED BY model_route_decisions_created_at_idx \
             WHERE created_at >= ?1 AND (created_at > ?1 OR id > ?2) AND created_at < ?3 \
             ORDER BY created_at, id LIMIT ?4",
        )?;
        let rows = statement.query_map(
            params![
                cursor_at,
                cursor_id,
                created_before,
                i64::try_from(limit).unwrap_or(i64::MAX)
            ],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        rows.collect::<rusqlite::Result<_>>()?
    };
    let mut batch = DetailStripBatch {
        examined: due.len(),
        ..DetailStripBatch::default()
    };
    {
        // `typeof` answers from the record header, so SQLite doesn't load the
        // blob's own pages for it.
        let mut state = tx.prepare(
            "SELECT typeof(detail_z) = 'blob', detail_stripped_at \
             FROM model_route_decisions WHERE id = ?1",
        )?;
        let mut drop_detail = tx.prepare(
            "UPDATE model_route_decisions SET detail_z = NULL, detail_stripped_at = ?2 \
             WHERE id = ?1",
        )?;
        let mut read = tx.prepare(
            "SELECT selected_route_key, score_json, quota_signal_json, explanation_json, \
                    requirements_json \
             FROM model_route_decisions WHERE id = ?1",
        )?;
        let mut compact = tx.prepare(
            "UPDATE model_route_decisions \
             SET score_json = ?2, quota_signal_json = ?3, detail_stripped_at = ?4 \
             WHERE id = ?1",
        )?;
        let mut compress = tx.prepare(
            "UPDATE model_route_decisions \
             SET score_json = ?2, quota_signal_json = ?3, requirements_json = ?4, detail_z = ?5 \
             WHERE id = ?1",
        )?;
        for (id, _) in &due {
            let sampled = in_full_detail_sample(id, sample_one_in);
            batch.sampled += usize::from(sampled);
            let (compressed, stripped_at): (bool, Option<i64>) =
                state.query_row([id], |row| Ok((row.get(0)?, row.get(1)?)))?;
            if stripped_at.is_some() || (compressed && sampled) {
                continue;
            }
            if compressed {
                drop_detail.execute(params![id, now_ms])?;
                batch.stripped += 1;
                continue;
            }
            // The row holds plain JSON: it was written before details were
            // compressed, or it has nothing to leave out.
            let (selected, score, quota, explanation, requirements): (
                Option<String>,
                String,
                Option<String>,
                Option<String>,
                String,
            ) = read.query_row([id], |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                ))
            })?;
            if sampled {
                let stored = split_detail(FullScoring {
                    requirements_json: &requirements,
                    score_json: &score,
                    quota_signal_json: quota.as_deref(),
                    selected_route_key: selected.as_deref(),
                    explanation_json: explanation.as_deref(),
                });
                if let Some(detail_z) = stored.detail_z {
                    compress.execute(params![
                        id,
                        stored.score_json,
                        stored.quota_signal_json,
                        stored.requirements_json,
                        detail_z
                    ])?;
                }
                continue;
            }
            let score = compact_score_json(&score, selected.as_deref(), explanation.as_deref());
            let quota = quota.as_deref().map(compact_quota_signal_json);
            compact.execute(params![id, score, quota, now_ms])?;
            batch.stripped += 1;
        }
    }
    if let Some((id, created_at)) = due.last() {
        tx.execute(
            "INSERT INTO model_route_decision_detail_cursor (singleton, created_at, decision_id) \
             VALUES (1, ?1, ?2) \
             ON CONFLICT(singleton) DO UPDATE SET \
               created_at = excluded.created_at, decision_id = excluded.decision_id",
            params![created_at, id],
        )?;
    }
    Ok(batch)
}

#[cfg(test)]
mod storage_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn the_sample_hash_is_fnv1a_64() {
        // Published FNV-1a 64-bit test vectors.
        assert_eq!(decision_id_hash(""), 0xcbf2_9ce4_8422_2325);
        assert_eq!(decision_id_hash("a"), 0xaf63_dc4c_8601_ec8c);
        assert_eq!(decision_id_hash("foobar"), 0x8594_4171_f739_67e8);
    }

    #[test]
    fn sample_membership_follows_the_rate() {
        let ids: Vec<String> = (0..2000).map(|index| format!("decision-{index}")).collect();
        let sampled = ids
            .iter()
            .filter(|id| in_full_detail_sample(id, 20))
            .count();
        // About one in twenty, from a hash rather than from insertion order.
        assert!((70..=130).contains(&sampled), "{sampled}");
        assert!(ids.iter().all(|id| in_full_detail_sample(id, 1)));
        assert!(!ids.iter().any(|id| in_full_detail_sample(id, 0)));
    }

    #[test]
    fn the_compact_score_keeps_the_picked_and_adequate_candidates_and_pricing() {
        let candidate = |route: &str| {
            json!({"routeKey": route, "model": route, "elo": 1.0, "eq": 1.0,
            "eloSource": "curated", "eqSource": "curated", "eligible": true})
        };
        let full = json!({
            "candidates": [candidate("a/pick"), candidate("b/also"), candidate("c/other"), candidate("d/other")],
            "adequacy": 1.0,
            "selectionCost": 0.2,
            "metrics": {"elo": {"fact": 1300.0, "target": 1250.0}},
            "objective": {"cost": 0.2, "taskPricing": {"valueMultiplier": 6.0, "finalCostUsd": 0.4}},
            "alsoAdequate": ["b/also"],
            "pricingMode": "basket",
        });
        let compact: Value = serde_json::from_str(&compact_score_json(
            &full.to_string(),
            Some("a/pick"),
            Some(r#"["picked a/pick"]"#),
        ))
        .unwrap();
        let kept: Vec<&str> = compact["candidates"]
            .as_array()
            .unwrap()
            .iter()
            .map(|candidate| candidate["routeKey"].as_str().unwrap())
            .collect();
        assert_eq!(kept, ["a/pick", "b/also"]);
        assert_eq!(compact["candidatesOmitted"], 2);
        for member in [
            "adequacy",
            "selectionCost",
            "metrics",
            "objective",
            "alsoAdequate",
            "pricingMode",
        ] {
            assert_eq!(compact[member], full[member], "{member}");
        }
    }

    #[test]
    fn panel_members_keep_their_candidates_and_odd_payloads_pass_through() {
        let panel = json!({"candidates": [{"routeKey": "a/one"}, {"routeKey": "b/two"}, {"routeKey": "c/three"}]});
        let compact: Value = serde_json::from_str(&compact_score_json(
            &panel.to_string(),
            None,
            Some(r#"{"members": ["a/one", "c/three"]}"#),
        ))
        .unwrap();
        assert_eq!(compact["candidates"].as_array().unwrap().len(), 2);
        assert_eq!(compact["candidatesOmitted"], 1);
        for raw in ["null", "{}", r#"{"accuracy":0.9,"cost":1.0}"#, "not json"] {
            assert_eq!(compact_score_json(raw, Some("a/b"), None), raw);
        }
    }

    #[test]
    fn the_compact_quota_summary_drops_only_the_signal_list() {
        let full = json!({"state": "present", "available": true, "refreshedAtMs": 5,
            "signals": [{"capacityKey": "a"}, {"capacityKey": "b"}]});
        let compact: Value =
            serde_json::from_str(&compact_quota_signal_json(&full.to_string())).unwrap();
        assert_eq!(
            compact,
            json!({"state": "present", "available": true, "refreshedAtMs": 5, "signalsOmitted": 2})
        );
        let none = r#"{"state":"none","reason":"quota signal: none (no cached readings)"}"#;
        assert_eq!(compact_quota_signal_json(none), none);
    }

    /// A decision as large as a live one: about 900 candidate rows (about
    /// 134 KB of `score_json`) and 160 quota signals (about 16 KB).
    pub(crate) fn live_sized_decision(id: &str) -> striatum_core::route_state_store::DecisionInput {
        let candidates: Vec<Value> = (0..900)
            .map(|index| {
                let route = format!(
                    "provider-{:02}/model-family-name-{index:03}:high",
                    index % 40
                );
                json!({"routeKey": route, "model": route, "elo": 1234.5, "eq": 1180.25,
                    "eloSource": "operator_grade", "eqSource": "curated", "eligible": false})
            })
            .collect();
        let also: Vec<String> = (0..15)
            .map(|index| {
                format!(
                    "provider-{:02}/model-family-name-{index:03}:high",
                    index % 40
                )
            })
            .collect();
        let score = json!({
            "candidates": candidates,
            "adequacy": 1.0, "rawAdequacy": 1.04, "selectionCost": 0.31,
            "metrics": {"elo": {"fact": 1300.0, "target": 1250.0, "fit": 1.0}},
            "objective": {"cost": 0.3, "quota": 0.01, "speedScore": 0.5, "selectionCost": 0.31,
                "taskPricing": {"valueMultiplier": 6.0, "finalCostUsd": 0.4, "priceUnit": "task"}},
            "alsoAdequate": also,
            "pricingMode": "basket",
        });
        let signals: Vec<Value> = (0..160)
            .map(|index| {
                json!({"capacityKey": format!("provider-{index:03}/pool-weekly"),
                "pressure": 0.125, "windowModel": "weekly", "exhaustedUntil": null})
            })
            .collect();
        striatum_core::route_state_store::DecisionInput {
            decision_id: Some(id.into()),
            decision_kind: "single".into(),
            target_agent: "mason".into(),
            requirements_json: r#"{"iq":70}"#.into(),
            selected_route_key: Some(also[0].clone()),
            score_json: score.to_string(),
            rejected_json: "[]".into(),
            explanation_json: Some(r#"["cost-primary"]"#.into()),
            quota_signal_json: Some(json!({"state": "present", "signals": signals}).to_string()),
            ..Default::default()
        }
    }

    /// Writer hold time of one compaction batch on live-sized decisions that
    /// still hold their detail as plain JSON, by batch size. Run it in release to size `DETAIL_STRIP_BATCH_ROWS`:
    /// `cargo test --release -p striatum-store --lib -- --ignored --nocapture
    /// measure_strip_batch_writer_hold`.
    #[test]
    #[ignore = "measurement, not a check"]
    fn measure_strip_batch_writer_hold() {
        use striatum_core::RouteStateStore;
        let scratch = cortexkit_test_support::ScratchDir::new("strip-batch-hold");
        let store = SqliteRouteStateStore::open(&crate::dev_descriptor(
            "strip-batch-hold",
            scratch.path().join("store.db").to_string_lossy(),
        ))
        .unwrap();
        let sizes = [1_usize, 2, 4, 8, 16, 32];
        let rounds = 8;
        let total: usize = sizes.iter().sum::<usize>() * rounds;
        let sample = live_sized_decision("probe");
        println!(
            "score_json {} bytes, quota_signal_json {} bytes",
            sample.score_json.len(),
            sample.quota_signal_json.as_ref().unwrap().len()
        );
        for index in 0..total {
            let input = live_sized_decision(&format!("dec-{index:05}"));
            store.record_decision(&input).unwrap();
            super::storage_tests::store_in_old_form(&store, &input);
        }
        for size in sizes {
            let mut holds: Vec<f64> = (0..rounds)
                .map(|_| {
                    let started = std::time::Instant::now();
                    let batch = store.strip_decision_detail(i64::MAX, 0, size, 1).unwrap();
                    assert_eq!(batch.stripped, size);
                    started.elapsed().as_secs_f64() * 1000.0
                })
                .collect();
            holds.sort_by(f64::total_cmp);
            println!(
                "batch {size:>2} rows: median {:.2} ms, max {:.2} ms, {:.2} ms per row",
                holds[rounds / 2],
                holds[rounds - 1],
                holds[rounds / 2] / size as f64
            );
        }
    }

    #[test]
    #[ignore = "release ledger deletion writer-hold measurement"]
    fn measure_ledger_retention_writer_hold() {
        use striatum_core::RouteStateStore;
        for compact in [false, true] {
            let scratch = cortexkit_test_support::ScratchDir::new("ledger-retention-hold");
            let store = SqliteRouteStateStore::open(&crate::dev_descriptor(
                "ledger-retention-hold",
                scratch.path().join("store.db").to_string_lossy(),
            ))
            .unwrap();
            for index in 0..512 {
                store
                    .record_decision(&live_sized_decision(&format!("dec-{index:05}")))
                    .unwrap();
            }
            if compact {
                for _ in 0..32 {
                    store.strip_decision_detail(i64::MAX, 0, 16, 1).unwrap();
                }
            }
            for round in 0..2 {
                let held = store.writer_hold_ns_for_test();
                let started = std::time::Instant::now();
                assert_eq!(
                    store.delete_decisions_older_than(i64::MAX, 256).unwrap(),
                    256
                );
                println!("ledger retention compact={compact} round={round} rows=256 wall_ms={:.3} writer_hold_ms={:.3}",
                    started.elapsed().as_secs_f64() * 1000.0,
                    (store.writer_hold_ns_for_test() - held) as f64 / 1_000_000.0,
                );
            }
        }
    }
}
