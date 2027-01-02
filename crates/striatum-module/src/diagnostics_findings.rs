//! `diagnostics.findings`: routing's read-only self-diagnosis.
//!
//! Routing can quietly wall a consumer off from every model it needs: a
//! credential fenced for days, a route cooled down for hours, a consumer whose
//! every request is refused, a band of requests that only one model can serve.
//! None of that is an error anywhere; each is a normal answer. This operation
//! reads the current blocking state and the decisions of a recent window and
//! reports each such condition as one finding, so a scheduled flow can wake
//! the operator's agent when one appears. A check with nothing to report adds
//! no finding, so a healthy routing module answers with an empty list.
//!
//! The checks:
//!
//! - `credential_fences`: every billing or entitlement fence on a vault
//!   credential. An error once its last confirmation is over an hour old.
//! - `route_blocks`: routes walled now (cooldown, exhausted quota, failure
//!   backoff), account holds, standing account pool blocks, walled key-pool
//!   credentials and models blocked on one login. An error when a whole
//!   route's block spans more than ten minutes.
//! - `refusal_rate`: consumers whose decisions in the window were mostly
//!   refusals, with counts by refusal code, read from the decision ledger.
//! - `empty_candidate_sets`: consumers and iq bands whose selections in the
//!   window had one adequate model or none, so a single wall stops them.
//!
//! Slot saturation is not checked: the caller sends its concurrency slot
//! counts with each request and routing stores none of them (see
//! `striatum_core::slot_saturation`), so there is no slot usage
//! over time to read.
//!
//! The operation never writes. In particular it reads credential fences raw
//! instead of through `credential_fences::live`, which lifts fences whose
//! vault listing changed.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use striatum_core::accounts::ResetTime;
use striatum_core::route_state_store::CredentialEntitlementFence;
use striatum_core::{RouteStateStore, RouteWallClass};
use striatum_store::{
    DiagnosticAccountBlock, DiagnosticAccountHold, DiagnosticDecision, DiagnosticKeyWall,
    DiagnosticLoginBlock, DiagnosticRouteWall, SqliteRouteStateStore,
};
use subc_protocol::{ErrorBody, Flags, Frame, FrameType, Priority};
use tokio::sync::mpsc;

use crate::storage_answers::StoreFailure;
use crate::{render_age, routing_v1, send, ModuleError, SharedStore};

/// The operation name, shared with prefrontal's operation of the same
/// shape.
pub(crate) const OP: &str = "diagnostics.findings";

/// The decision window when the request names none: six hours.
const DEFAULT_WINDOW_MS: u64 = 6 * 60 * 60 * 1000;
/// The longest window a request may ask for: seven days.
const MAX_WINDOW_MS: u64 = 7 * 24 * 60 * 60 * 1000;
/// The reply, envelope included, stays under 64 KiB.
const MAX_REPLY_BYTES: usize = 64 * 1024;
const MAX_SAMPLES: usize = 5;
const MAX_SUMMARY_CHARS: usize = 400;
const MAX_DETAIL_CHARS: usize = 160;
/// How many of the window's newest decisions are read at most. A window with
/// more is read from its newest end and the summaries say so.
const DECISION_SCAN_LIMIT: usize = 20_000;
/// A credential fence last confirmed longer ago than this is an error.
const FENCE_ERROR_AGE_MS: i64 = 60 * 60 * 1000;
/// A whole-route block spanning longer than this is an error.
const ROUTE_BLOCK_ERROR_MS: i64 = 10 * 60 * 1000;
/// The fewest decisions a consumer needs in the window before its refusal
/// share is judged, so one unlucky request is not reported as a pattern.
const REFUSAL_MIN_DECISIONS: usize = 3;
/// Requests are grouped by iq in bands of this width.
const IQ_BAND_WIDTH: f64 = 10.0;

const CHECK_CREDENTIAL_FENCES: &str = "credential_fences";
const CHECK_ROUTE_BLOCKS: &str = "route_blocks";
const CHECK_REFUSAL_RATE: &str = "refusal_rate";
const CHECK_EMPTY_CANDIDATE_SETS: &str = "empty_candidate_sets";
const CHECK_UNSCORED_ADMISSIBLE_MODEL: &str = "unscored_admissible_model";
const CHECK_UNSCORED_REACHABLE_MODEL: &str = "unscored_reachable_model";
const CHECK_DORMANT_MODEL_CONFIG: &str = "dormant_model_config";
const CHECK_MISSING_MODEL_CHOICE: &str = "missing_model_choice";
const CHECK_LOGIN_WITHOUT_PROVIDER: &str = crate::causes::doctor::LOGIN_WITHOUT_PROVIDER.code;

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    window_ms: Option<u64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Severity {
    Info,
    Warning,
    Error,
}

/// One condition one check found.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub(crate) struct Finding {
    pub check: &'static str,
    /// Identifies the condition within its check, stable across reports, so
    /// a reader can tell a new finding from one it has already seen.
    pub key: String,
    pub severity: Severity,
    pub count: u64,
    pub first_seen_ms: i64,
    pub last_seen_ms: i64,
    pub summary: String,
    pub samples: Vec<Value>,
    pub hint: String,
}

/// The store and live snapshots that the checks read.
pub(crate) struct Evidence {
    pub dormant_model_keys: Vec<String>,
    pub manual_upsert_model_keys: BTreeSet<String>,
    pub missing_model_choices: Vec<crate::config_overrides::MissingChoice>,
    pub catalog_version: Option<i64>,
    pub unscored_admissible_models: Vec<striatum_store::UnscoredAdmissibleModel>,
    pub unscored_reachable_models: Vec<crate::unscored_reachable::ReachableModel>,
    unmapped_logins: Option<(i64, Vec<String>)>,
    pub fences: Vec<CredentialEntitlementFence>,
    pub route_walls: Vec<DiagnosticRouteWall>,
    pub model_retirements: Vec<striatum_store::ModelRetirement>,
    pub holds: Vec<DiagnosticAccountHold>,
    pub account_blocks: Vec<DiagnosticAccountBlock>,
    pub key_walls: Vec<DiagnosticKeyWall>,
    pub login_blocks: Vec<DiagnosticLoginBlock>,
    pub decisions: Vec<DiagnosticDecision>,
    /// The window held more decisions than were read.
    pub decisions_truncated: bool,
    /// Every catalog model as `provider/model`.
    pub catalog_models: BTreeSet<String>,
    /// Latest quota state for subscription billing-hold wording. Entitlement
    /// refusals remain independent of quota utilization.
    pub quota: crate::account_quota::AccountQuotaState,
}

impl Evidence {
    pub(crate) fn gather(
        store: &SqliteRouteStateStore,
        now_ms: i64,
        window_ms: i64,
    ) -> Result<Self, StoreFailure> {
        let decisions = store.diagnostic_decisions(
            now_ms.saturating_sub(window_ms),
            now_ms,
            DECISION_SCAN_LIMIT + 1,
        )?;
        let decisions_truncated = decisions.len() > DECISION_SCAN_LIMIT;
        let decisions = if decisions_truncated {
            decisions[decisions.len() - DECISION_SCAN_LIMIT..].to_vec()
        } else {
            decisions
        };
        Ok(Self {
            dormant_model_keys: Vec::new(),
            manual_upsert_model_keys: BTreeSet::new(),
            missing_model_choices: Vec::new(),
            catalog_version: store
                .fusiform_catalog_cursor()?
                .map(|cursor| cursor.catalog_version),
            unscored_admissible_models: store
                .unscored_admissible_models(now_ms.saturating_sub(window_ms), now_ms)?,
            unscored_reachable_models: Vec::new(),
            unmapped_logins: None,
            fences: store.credential_entitlement_fences()?,
            route_walls: store.diagnostic_route_walls(now_ms)?,
            model_retirements: crate::account_state::snapshot(store)?
                .blocks
                .model_retirements()
                .cloned()
                .collect(),
            holds: store.diagnostic_account_holds(now_ms)?,
            account_blocks: store.diagnostic_account_blocks()?,
            key_walls: store.diagnostic_key_walls(now_ms)?,
            login_blocks: store.diagnostic_login_blocks(now_ms)?,
            decisions,
            decisions_truncated,
            catalog_models: store
                .get_facts()?
                .iter()
                .map(|fact| striatum_core::make_capacity_key(&fact.provider_id, &fact.model_id))
                .collect(),
            quota: crate::ACCOUNT_QUOTA
                .get()
                .and_then(|quota| quota.lock().ok().map(|state| state.clone()))
                .unwrap_or_else(|| crate::account_quota::restore_account_state(store)),
        })
    }
}

/// The reply: the findings, most severe first. When they do not all fit
/// under the size cap, the least severe are left out.
pub(crate) fn report(evidence: &Evidence, now_ms: i64, window_ms: i64) -> Value {
    let mut findings = Vec::new();
    findings.extend(credential_fences(
        &evidence.fences,
        &evidence.quota,
        &evidence.account_blocks,
        now_ms,
    ));
    findings.extend(route_blocks(evidence, now_ms));
    findings.extend(evidence.model_retirements.iter().map(|report| {
        let route = striatum_core::make_capacity_key(&report.provider, &report.model);
        let status = report.status.map(|code| format!(" (HTTP {code})")).unwrap_or_default();
        Finding {
            check: "model_retired_reported",
            key: route.clone(),
            severity: Severity::Warning,
            count: 1,
            first_seen_ms: report.observed_at_ms,
            last_seen_ms: report.observed_at_ms,
            summary: clip(&format!("{} reported that {} is retired: {}{status}", report.provider, report.model, report.provider_code), MAX_SUMMARY_CHARS),
            samples: vec![json!(report)],
            hint: format!("Verify the retirement with the provider and mark {route} deprecated or absent in the model catalog; if the report is wrong, run `ck striatum fences clear --model {route}`."),
        }
    }));
    findings.extend(refusal_rate(evidence));
    findings.extend(empty_candidate_sets(evidence));
    if let Some((listed_at, ids)) = &evidence.unmapped_logins {
        findings.extend(login_without_provider(*listed_at, ids));
    }
    findings.extend(evidence.missing_model_choices.iter().map(|choice| Finding {
        check: CHECK_MISSING_MODEL_CHOICE,
        key: format!("{}={}", choice.setting, choice.model),
        severity: if choice.stops {
            Severity::Error
        } else {
            Severity::Warning
        },
        count: 1,
        first_seen_ms: now_ms,
        last_seen_ms: now_ms,
        summary: clip(
            &format!(
                "{} names {}, which the Model Catalog doesn't offer any more, so {}",
                choice.setting,
                choice.model,
                if choice.stops {
                    format!("requests of {} are refused", choice.consumer)
                } else {
                    "routing goes on to the next model of the list".to_owned()
                }
            ),
            MAX_SUMMARY_CHARS,
        ),
        samples: vec![json!({"config_key": choice.setting, "model": choice.model,
            "catalog_version": evidence.catalog_version})],
        hint: "Name another model there, or delete the entry to let routing choose.".into(),
    }));
    findings.extend(evidence.dormant_model_keys.iter().map(|key| Finding {
        check: CHECK_DORMANT_MODEL_CONFIG,
        key: format!("models.{key}"),
        severity: Severity::Warning,
        count: 1,
        first_seen_ms: now_ms,
        last_seen_ms: now_ms,
        summary: clip(&if evidence.manual_upsert_model_keys.contains(key) {
            format!("models.{key} names a model Fusiform doesn't serve; its route exists only as a manual upsert, so the settings still apply to it")
        } else {
            format!("models.{key} names a model the catalog doesn't serve, so the setting does nothing")
        }, MAX_SUMMARY_CHARS),
        samples: vec![json!({"config_key": format!("models.{key}"), "catalog_version": evidence.catalog_version,
            "manual_upsert": evidence.manual_upsert_model_keys.contains(key)})],
        hint: "Fix the model id or delete the entry from the routing settings file. Right after routing starts, the catalog may still be loading; if so, the finding clears on its own.".into(),
    }));
    findings.extend(
        evidence
            .unscored_admissible_models
            .iter()
            .map(|row| Finding {
                check: CHECK_UNSCORED_ADMISSIBLE_MODEL,
                key: row.model.clone(),
                severity: Severity::Info,
                count: 1,
                first_seen_ms: row.first_seen_ms,
                last_seen_ms: row.last_seen_ms,
                summary: clip(
                    &format!(
                        "{} was admissible without a Fusiform operator grade",
                        row.model
                    ),
                    MAX_SUMMARY_CHARS,
                ),
                samples: vec![json!({"model": row.model, "first_seen_ms": row.first_seen_ms})],
                hint: format!("ask the operator to grade {} in Fusiform", row.model),
            }),
    );
    findings.extend(evidence.unscored_reachable_models.iter().map(|row| Finding {
        check: CHECK_UNSCORED_REACHABLE_MODEL,
        key: row.model.clone(),
        severity: Severity::Info,
        count: 1,
        first_seen_ms: row.sighting.first_seen_ms,
        last_seen_ms: row.sighting.last_seen_ms,
        summary: clip(&format!("{} is reachable without an operator grade", row.model), MAX_SUMMARY_CHARS),
        samples: vec![json!({"model": row.model, "routes": row.routes, "first_seen_ms": row.sighting.first_seen_ms})],
        hint: format!("ask the operator to grade {} in Fusiform", row.model),
    }));
    let check_rank = |check: &str| {
        [
            CHECK_CREDENTIAL_FENCES,
            CHECK_ROUTE_BLOCKS,
            "model_retired_reported",
            CHECK_REFUSAL_RATE,
            CHECK_EMPTY_CANDIDATE_SETS,
            CHECK_UNSCORED_ADMISSIBLE_MODEL,
            CHECK_UNSCORED_REACHABLE_MODEL,
            CHECK_DORMANT_MODEL_CONFIG,
            CHECK_LOGIN_WITHOUT_PROVIDER,
        ]
        .iter()
        .position(|known| *known == check)
    };
    findings.sort_by(|left, right| {
        right
            .severity
            .cmp(&left.severity)
            .then_with(|| check_rank(left.check).cmp(&check_rank(right.check)))
            .then_with(|| right.count.cmp(&left.count))
            .then_with(|| left.key.cmp(&right.key))
    });
    // Keep the most severe findings that fit: the reply frame body is the
    // envelope with an empty list, plus each kept finding and a separator.
    let envelope = json!({
        "result": {
            "generated_at_ms": now_ms,
            "window_ms": window_ms,
            "findings": [],
        }
    });
    let mut used = serde_json::to_vec(&envelope).map_or(0, |body| body.len());
    let mut kept = Vec::with_capacity(findings.len());
    for finding in findings {
        let Ok(mut value) = serde_json::to_value(&finding) else {
            continue;
        };
        if matches!(
            finding.check,
            CHECK_UNSCORED_ADMISSIBLE_MODEL | CHECK_UNSCORED_REACHABLE_MODEL
        ) {
            value["model"] = json!(finding.key);
        }
        if finding.check == CHECK_UNSCORED_REACHABLE_MODEL {
            value["routes"] = finding.samples[0]["routes"].clone();
        }
        if finding.check == CHECK_LOGIN_WITHOUT_PROVIDER {
            if let Some(cause) =
                crate::causes::local_cause(&crate::causes::doctor::LOGIN_WITHOUT_PROVIDER, [])
            {
                value["causes"] = json!([cause]);
            }
        }
        let size = serde_json::to_vec(&value).map_or(usize::MAX, |body| body.len()) + 1;
        if used.saturating_add(size) >= MAX_REPLY_BYTES {
            break;
        }
        used += size;
        kept.push(value);
    }
    json!({
        "generated_at_ms": now_ms,
        "window_ms": window_ms,
        "findings": kept,
    })
}

fn login_without_provider(listed_at: i64, ids: &[String]) -> Option<Finding> {
    let distinct: BTreeSet<_> = ids.iter().map(String::as_str).collect();
    if distinct.is_empty() {
        return None;
    }
    let shown: Vec<_> = distinct.iter().take(MAX_SAMPLES).copied().collect();
    let mut names = shown.join(", ");
    if distinct.len() > shown.len() {
        names.push_str(&format!(" and {} more", distinct.len() - shown.len()));
    }
    Some(Finding {
        check: CHECK_LOGIN_WITHOUT_PROVIDER,
        key: CHECK_LOGIN_WITHOUT_PROVIDER.into(),
        severity: Severity::Info,
        count: distinct.len() as u64,
        first_seen_ms: listed_at,
        last_seen_ms: listed_at,
        summary: format!("These keys or sign-ins name no provider, so routing offers no model from them: {names}. `ck auth status` shows more about them."),
        samples: shown.into_iter().map(|id| json!({"credential_id":id})).collect(),
        hint: String::new(),
    })
}

#[cfg(test)]
fn reply_bytes(reply: &Value) -> usize {
    serde_json::to_vec(&json!({ "result": reply }))
        .map(|body| body.len())
        .unwrap_or(usize::MAX)
}

fn clip(text: &str, limit: usize) -> String {
    if text.chars().count() <= limit {
        return text.to_owned();
    }
    let mut clipped: String = text.chars().take(limit.saturating_sub(1)).collect();
    clipped.push('…');
    clipped
}

/// What a person does to have a blocked login used again at once.
fn clear_hint(credential: &str) -> String {
    format!(
        "To have routing try the login again at once, run `ck striatum fences clear {credential}`."
    )
}

fn age(now_ms: i64, then_ms: i64) -> String {
    render_age(u64::try_from(now_ms.saturating_sub(then_ms)).unwrap_or(0))
}

// ---------------------------------------------------------------------------
// credential_fences
// ---------------------------------------------------------------------------

fn credential_fences(
    fences: &[CredentialEntitlementFence],
    quota: &crate::account_quota::AccountQuotaState,
    blocks: &[DiagnosticAccountBlock],
    now_ms: i64,
) -> Vec<Finding> {
    fences
        .iter()
        .map(|fence| {
            let age_ms = now_ms.saturating_sub(fence.observed_at_ms).max(0);
            let billing = crate::credential_fences::is_billing_code(&fence.code);
            let signed_out = fence.code == striatum_core::route_state_store::SIGNED_OUT_FENCE_CODE;
            let kind = if signed_out { "sign_in" } else if billing { "billing" } else { "entitlement" };
            let account_id =
                crate::credential_fences::roster_account_id(quota, &fence.credential_id)
                    .or_else(|| Some(fence.credential_id.clone()));
            // A stored pool block keeps its reset even after the reading ages
            // out. Diagnostics must describe the durable hold, not a probe.
            let prefix = crate::credential_fences::quota_hold_prefix(fence);
            let stored_reset = blocks.iter().filter(|block| block.fence_id.starts_with(&prefix))
                .filter_map(|block| serde_json::from_str::<striatum_core::accounts::Fence>(&block.fence_json).ok())
                .filter_map(|block| match block.reset { ResetTime::At(reset) if reset > now_ms => Some(reset), _ => None })
                .max();
            let has_signal = stored_reset.is_some() || account_id.as_deref().is_some_and(|account| {
                crate::credential_fences::has_quota_signal_for_account(quota, account)
            });
            let reading_reset = account_id.as_deref().and_then(|account| {
                crate::credential_fences::exhausted_quota_reset_for_account(
                    quota, account, now_ms, &Default::default(),
                )
            });
            let quota_reset = stored_reset.into_iter().chain(reading_reset).max();
            if billing && has_signal {
                if let Some(reset) = quota_reset.filter(|reset| *reset > now_ms) {
                    let reset_label = crate::account_selection::rfc3339(reset);
                    return Finding {
                        check: CHECK_CREDENTIAL_FENCES,
                        key: format!("{}/{}", fence.provider_id, fence.credential_id),
                        severity: if age_ms > FENCE_ERROR_AGE_MS {
                            Severity::Error
                        } else {
                            Severity::Warning
                        },
                        count: 1,
                        first_seen_ms: fence.observed_at_ms,
                        last_seen_ms: now_ms,
                        summary: clip(
                            &format!(
                                "{} is quota-held on credential {} until {} ({}: {}), last confirmed {} ago; routing will not use {} through that credential and admits no probe",
                                fence.provider_id,
                                fence.credential_id,
                                reset_label,
                                kind,
                                fence.code,
                                age(now_ms, fence.observed_at_ms),
                                fence.provider_id,
                            ),
                            MAX_SUMMARY_CHARS,
                        ),
                        samples: vec![json!({
                            "provider_id": fence.provider_id,
                            "credential_id": fence.credential_id,
                            "code": fence.code,
                            "kind": kind,
                            "quota_hold": true,
                            "reset_at_ms": reset,
                            "age_ms": age_ms,
                            "observed_at_ms": fence.observed_at_ms,
                        })],
                        hint: format!(
                            "The subscription quota for {} is exhausted until {} ({}). Routing holds the account until then; a fresh quota reading with headroom lifts it early. No timed probe is admitted.",
                            fence.provider_id, reset_label, fence.code
                        ),
                    };
                }
                let summary = format!(
                    "{} is fenced on credential {} ({kind}: {}), last confirmed {} ago; routing will not use {} through that credential (subscription quota signal present)",
                    fence.provider_id,
                    fence.credential_id,
                    fence.code,
                    age(now_ms, fence.observed_at_ms),
                    fence.provider_id,
                );
                let hint = format!(
                    "Check the account's plan and its quota reading. A reading with room ends the block, and without a fresh reading routing lets one request test the login every 15m. {}",
                    clear_hint(&fence.credential_id)
                );
                return Finding {
                    check: CHECK_CREDENTIAL_FENCES,
                    key: format!("{}/{}", fence.provider_id, fence.credential_id),
                    severity: if age_ms > FENCE_ERROR_AGE_MS {
                        Severity::Error
                    } else {
                        Severity::Warning
                    },
                    count: 1,
                    first_seen_ms: fence.observed_at_ms,
                    last_seen_ms: now_ms,
                    summary: clip(&summary, MAX_SUMMARY_CHARS),
                    samples: vec![json!({
                        "provider_id": fence.provider_id,
                        "credential_id": fence.credential_id,
                        "code": fence.code,
                        "kind": kind,
                        "age_ms": age_ms,
                        "observed_at_ms": fence.observed_at_ms,
                    })],
                    hint,
                };
            }
            let hint = if signed_out {
                "Sign in to this account again. A usable new vault listing clears the sign-in fence immediately. If the vault never marks it unusable, routing allows one recovery probe after at most 1h; a vault listing that still needs sign-in cannot be probed.".into()
            } else if billing {
                format!(
                    "Top up the credential's paid balance. {} Non-quota refusals permit one probe after at most 1h; quota holds recheck every 15m without a fresh reading.",
                    clear_hint(&fence.credential_id)
                )
            } else {
                format!(
                    "The provider refused this credential ({}). Check the account's entitlement and client requirements. {} Routing also admits one probe request on it every 1h.",
                    fence.code,
                    clear_hint(&fence.credential_id)
                )
            };
            Finding {
                check: CHECK_CREDENTIAL_FENCES,
                key: format!("{}/{}", fence.provider_id, fence.credential_id),
                severity: if age_ms > FENCE_ERROR_AGE_MS {
                    Severity::Error
                } else {
                    Severity::Warning
                },
                count: 1,
                first_seen_ms: fence.observed_at_ms,
                last_seen_ms: now_ms,
                summary: clip(
                    &format!(
                        "{} is fenced on credential {} ({kind}: {}), last confirmed {} ago; routing will not use {} through that credential",
                        fence.provider_id,
                        fence.credential_id,
                        fence.code,
                        age(now_ms, fence.observed_at_ms),
                        fence.provider_id,
                    ),
                    MAX_SUMMARY_CHARS,
                ),
                samples: vec![json!({
                    "provider_id": fence.provider_id,
                    "credential_id": fence.credential_id,
                    "code": fence.code,
                    "kind": kind,
                    "age_ms": age_ms,
                    "observed_at_ms": fence.observed_at_ms,
                })],
                hint,
            }
        })
        .collect()
}

// ---------------------------------------------------------------------------
// route_blocks
// ---------------------------------------------------------------------------

/// One live wall on one route, reduced to what the finding names.
struct RouteWall<'a> {
    row: &'a DiagnosticRouteWall,
    /// `cooldown_active`, `quota_exhausted` or `backoff_active`: the wall
    /// with the latest deadline, named as the selection's rejection names it.
    reason: &'static str,
    until_ms: i64,
    detail: Option<String>,
}

/// The route's latest live wall. A cooldown or quota wall recorded from an
/// error that concerns one account is set aside, exactly as selection sets it
/// aside, because it does not block the route for other accounts.
fn live_route_wall(row: &DiagnosticRouteWall, now_ms: i64) -> Option<RouteWall<'_>> {
    let account_scoped =
        striatum_core::account_wall::account_scoped_wall(row.last_error.as_deref(), row.wall_class);
    let mut candidates = Vec::new();
    if !account_scoped {
        candidates.push((
            "cooldown_active",
            row.cooldown_until,
            row.last_error.clone(),
        ));
        candidates.push((
            "quota_exhausted",
            row.quota_exhausted_until,
            row.last_error.clone(),
        ));
    }
    candidates.push((
        "backoff_active",
        row.failure_backoff_until,
        row.failure_backoff_reason.clone(),
    ));
    candidates
        .into_iter()
        .filter_map(|(reason, until, detail)| {
            let until_ms = until? as i64;
            (until_ms > now_ms).then_some((reason, until_ms, detail))
        })
        .max_by_key(|(_, until_ms, _)| *until_ms)
        .map(|(reason, until_ms, detail)| RouteWall {
            row,
            reason,
            until_ms,
            detail: detail.map(|detail| clip(&detail, MAX_DETAIL_CHARS)),
        })
}

fn route_blocks(evidence: &Evidence, now_ms: i64) -> Vec<Finding> {
    let mut findings = Vec::new();
    findings.extend(whole_route_blocks(&evidence.route_walls, now_ms));
    findings.extend(account_holds(&evidence.holds, now_ms));
    findings.extend(account_pool_blocks(&evidence.account_blocks, now_ms));
    findings.extend(key_walls(&evidence.key_walls, now_ms));
    findings.extend(login_blocks(&evidence.login_blocks, now_ms));
    findings
}

/// One finding per model whose routes are walled, so a wall on every
/// variant of one model reads as one block.
fn whole_route_blocks(rows: &[DiagnosticRouteWall], now_ms: i64) -> Vec<Finding> {
    let mut by_model: BTreeMap<&str, Vec<RouteWall<'_>>> = BTreeMap::new();
    for wall in rows.iter().filter_map(|row| live_route_wall(row, now_ms)) {
        by_model
            .entry(wall.row.capacity_key.as_str())
            .or_default()
            .push(wall);
    }
    by_model
        .into_iter()
        .map(|(model, walls)| {
            // The block started when its error was recorded; a wall with no
            // recorded error time is counted from now.
            let started_ms = walls
                .iter()
                .map(|wall| wall.row.last_error_at.filter(|at| *at <= now_ms).unwrap_or(now_ms))
                .min()
                .unwrap_or(now_ms);
            let expires_ms = walls.iter().map(|wall| wall.until_ms).max().unwrap_or(now_ms);
            let longest = walls
                .iter()
                .max_by_key(|wall| wall.until_ms)
                .expect("a model has at least one wall");
            let reasons: BTreeSet<&str> = walls.iter().map(|wall| wall.reason).collect();
            let reasons = reasons.into_iter().collect::<Vec<_>>().join(", ");
            let billing = walls
                .iter()
                .any(|wall| wall.row.wall_class == Some(RouteWallClass::Billing));
            let hint = if billing {
                format!("A billing wall: the provider wants payment on this account. Top it up, then route.clear_cooldown {} lifts the wall for this model and all its variants.", json!({"routeKey": model}))
            } else if longest.reason == "backoff_active" {
                "Repeated terminal failures backed this route off. Fix the cause the reason names; routing tries the route again when the backoff expires, after at most an hour.".into()
            } else {
                format!("Routing returns to the route when the wall expires. If the provider's quota view shows headroom, route.clear_cooldown {} lifts the wall for this model and all its variants now.", json!({"routeKey": model}))
            };
            Finding {
                check: CHECK_ROUTE_BLOCKS,
                key: format!("route:{model}"),
                severity: if expires_ms.saturating_sub(started_ms) > ROUTE_BLOCK_ERROR_MS {
                    Severity::Error
                } else {
                    Severity::Warning
                },
                count: walls.len() as u64,
                first_seen_ms: started_ms,
                last_seen_ms: now_ms,
                summary: clip(
                    &format!(
                        "{model}: {} route(s) blocked ({reasons}) for {} more (until {}, blocked {} so far){}",
                        walls.len(),
                        age(expires_ms, now_ms),
                        crate::account_selection::rfc3339(expires_ms),
                        age(now_ms, started_ms),
                        longest
                            .detail
                            .as_deref()
                            .map(|detail| format!("; reason: {detail}"))
                            .unwrap_or_default(),
                    ),
                    MAX_SUMMARY_CHARS,
                ),
                samples: walls
                    .iter()
                    .take(MAX_SAMPLES)
                    .map(|wall| {
                        json!({
                            "route_key": wall.row.route_key,
                            "reason": wall.reason,
                            "detail": wall.detail,
                            "wall_class": wall.row.wall_class.map(|class| class.as_str()),
                            "retry_after_ms": wall.until_ms.saturating_sub(now_ms),
                            "expires_at_ms": wall.until_ms,
                        })
                    })
                    .collect(),
                hint: hint.to_owned(),
            }
        })
        .collect()
}

/// One finding per held account.
fn account_holds(holds: &[DiagnosticAccountHold], now_ms: i64) -> Vec<Finding> {
    let mut by_account: BTreeMap<(&str, &str), Vec<&DiagnosticAccountHold>> = BTreeMap::new();
    for hold in holds {
        by_account
            .entry((hold.provider.as_str(), hold.account_id.as_str()))
            .or_default()
            .push(hold);
    }
    by_account
        .into_iter()
        .map(|((provider, account), holds)| {
            let expiry = |hold: &DiagnosticAccountHold| {
                hold.created_at
                    .saturating_add(hold.retry_after_s.saturating_mul(1000))
            };
            let expires_ms = holds.iter().map(|hold| expiry(hold)).max().unwrap_or(now_ms);
            let first_ms = holds.iter().map(|hold| hold.created_at).min().unwrap_or(now_ms);
            let basis: BTreeSet<&str> = holds.iter().map(|hold| hold.basis.as_str()).collect();
            Finding {
                check: CHECK_ROUTE_BLOCKS,
                key: format!("hold:{provider}/{account}"),
                severity: Severity::Warning,
                count: holds.len() as u64,
                first_seen_ms: first_ms,
                last_seen_ms: now_ms,
                summary: clip(
                    &format!(
                        "{provider} account {account} is in a short hold ({}); conversations on it retry in {}",
                        basis.into_iter().collect::<Vec<_>>().join(", "),
                        age(expires_ms, now_ms),
                    ),
                    MAX_SUMMARY_CHARS,
                ),
                samples: holds
                    .iter()
                    .rev()
                    .take(MAX_SAMPLES)
                    .map(|hold| {
                        json!({
                            "provider": hold.provider,
                            "account_id": hold.account_id,
                            "credential_id": hold.credential_id,
                            "reason": hold.basis,
                            "retry_after_s": hold.retry_after_s,
                            "reset_at_ms": hold.reset_at,
                            "expires_at_ms": expiry(hold),
                        })
                    })
                    .collect(),
                hint: "A hold keeps a conversation on its account until a reset that is close. No action is needed unless holds on this account keep recurring.".to_owned(),
            }
        })
        .collect()
}

/// The part of a pool key a finding names: the pool's name, or its window
/// length and model scope, or the whole account for a block without a pool.
fn pool_label(pool_key_json: Option<&str>) -> String {
    let Some(pool) = pool_key_json.and_then(|text| serde_json::from_str::<Value>(text).ok()) else {
        return "whole_account".to_owned();
    };
    if let Some(name) = pool["name"].as_str() {
        return name.to_owned();
    }
    let window = pool["window_minutes"]
        .as_u64()
        .map_or_else(|| "unknown".to_owned(), |minutes| format!("{minutes}m"));
    let scope = match (
        pool["scope"]["kind"].as_str(),
        pool["scope"]["value"].as_str(),
    ) {
        (Some(kind), Some(value)) => format!("{kind}:{value}"),
        (Some(kind), None) => kind.to_owned(),
        _ => "unknown".to_owned(),
    };
    format!("{window}/{scope}")
}

/// One finding per standing pool block. A block whose reset has passed is
/// lifted by the next admission on its provider, so it no longer blocks.
fn account_pool_blocks(blocks: &[DiagnosticAccountBlock], now_ms: i64) -> Vec<Finding> {
    blocks
        .iter()
        .filter_map(|block| {
            let evidence = serde_json::from_str::<Value>(&block.fence_json).unwrap_or(Value::Null);
            let reset_ms = serde_json::from_value::<ResetTime>(evidence["reset"].clone())
                .ok()
                .and_then(ResetTime::at_ms);
            let retry_hint_ms = evidence["retry_hint_ms"].as_i64();
            let expires_ms = match (reset_ms, retry_hint_ms) {
                (Some(reset), Some(hint)) => Some(reset.min(hint)),
                (reset, hint) => reset.or(hint),
            };
            if expires_ms.is_some_and(|expires| expires <= now_ms) {
                return None;
            }
            let pool = pool_label(block.pool_key_json.as_deref());
            let until = expires_ms.map_or_else(
                || "with no known reset; a fresh quota reading lifts it".to_owned(),
                |expires| {
                    format!(
                        "for {} more (until {})",
                        age(expires, now_ms),
                        crate::account_selection::rfc3339(expires)
                    )
                },
            );
            Some(Finding {
                check: CHECK_ROUTE_BLOCKS,
                key: format!("pool_block:{}/{}/{pool}", block.provider, block.account_id),
                severity: Severity::Warning,
                count: 1,
                first_seen_ms: block.observed_at,
                last_seen_ms: now_ms,
                summary: clip(
                    &format!(
                        "{} account {} has pool {pool} blocked ({}) {until}",
                        block.provider, block.account_id, block.source
                    ),
                    MAX_SUMMARY_CHARS,
                ),
                samples: vec![json!({
                    "provider": block.provider,
                    "account_id": block.account_id,
                    "pool": pool,
                    "reason": block.source,
                    "retry_after_ms": expires_ms.map(|expires| expires.saturating_sub(now_ms)),
                    "expires_at_ms": expires_ms,
                    "observed_at_ms": block.observed_at,
                })],
                hint: "The account's quota pool is confirmed exhausted; routing serves the pool's models from other accounts until it resets. If it outlasts its reset, check with `ck health striatum` that quota readings still arrive.".to_owned(),
            })
        })
        .collect()
}

/// One finding per key-pool credential walled or cooling down.
fn key_walls(walls: &[DiagnosticKeyWall], now_ms: i64) -> Vec<Finding> {
    walls
        .iter()
        .map(|wall| {
            let live = |until: Option<i64>| until.filter(|until| *until > now_ms);
            let (reason, expires_ms) = match (live(wall.walled_until), live(wall.cooldown_until)) {
                (Some(walled), cooldown) if cooldown.is_none_or(|cooldown| walled >= cooldown) => {
                    (wall.wall_reason.as_deref().unwrap_or("billing_wall"), walled)
                }
                (_, Some(cooldown)) => (wall.cooldown_reason.as_deref().unwrap_or("cooldown"), cooldown),
                _ => ("unknown", now_ms),
            };
            Finding {
                check: CHECK_ROUTE_BLOCKS,
                key: format!("key_wall:{}/{}", wall.provider, wall.credential_id),
                severity: Severity::Warning,
                count: 1,
                first_seen_ms: wall.updated_at,
                last_seen_ms: now_ms,
                summary: clip(
                    &format!(
                        "{} pool key {} is walled ({}) for {} more",
                        wall.provider,
                        wall.credential_id,
                        clip(reason, MAX_DETAIL_CHARS),
                        age(expires_ms, now_ms),
                    ),
                    MAX_SUMMARY_CHARS,
                ),
                samples: vec![json!({
                    "provider": wall.provider,
                    "credential_id": wall.credential_id,
                    "reason": clip(reason, MAX_DETAIL_CHARS),
                    "retry_after_ms": expires_ms.saturating_sub(now_ms),
                    "expires_at_ms": expires_ms,
                })],
                hint: format!("A billing wall holds until its re-probe time; top the key up. A rate-limit cooldown ends at the provider's retry-after. {}", clear_hint(&wall.credential_id)),
            }
        })
        .collect()
}

/// One finding per model that is blocked on one login.
fn login_blocks(blocks: &[DiagnosticLoginBlock], now_ms: i64) -> Vec<Finding> {
    blocks
        .iter()
        .map(|block| {
            let next_test = if block.next_test_at > now_ms {
                format!(
                    "one request may test it in {} (at {})",
                    age(block.next_test_at, now_ms),
                    crate::account_selection::rfc3339(block.next_test_at)
                )
            } else {
                "one request may test it now, unless a fresh quota reading shows no room".to_owned()
            };
            Finding {
                check: CHECK_ROUTE_BLOCKS,
                key: format!(
                    "login_block:{}/{}/{}/{}",
                    block.provider,
                    block.credential_id,
                    block.model,
                    block.kind.name()
                ),
                severity: Severity::Warning,
                count: 1,
                first_seen_ms: block.since,
                last_seen_ms: now_ms,
                summary: clip(
                    &format!(
                        "{}/{} is blocked on login {} since {} ({} so far); {next_test}. {}",
                        block.provider,
                        block.model,
                        block.credential_id,
                        crate::account_selection::rfc3339(block.since),
                        age(now_ms, block.since),
                        block.kind.meaning().reason,
                    ),
                    MAX_SUMMARY_CHARS,
                ),
                samples: vec![json!({
                    "provider": block.provider,
                    "credential_id": block.credential_id,
                    "model": block.model,
                    "reason": block.kind.name(),
                    "since_ms": block.since,
                    "next_test_at_ms": block.next_test_at,
                })],
                hint: format!(
                    "Other logins that serve the model stay in use. {}",
                    clear_hint(&block.credential_id)
                ),
            }
        })
        .collect()
}

// ---------------------------------------------------------------------------
// refusal_rate
// ---------------------------------------------------------------------------

/// The note decision-based summaries carry when the window held more
/// decisions than were read.
fn truncation_note(evidence: &Evidence) -> &'static str {
    if evidence.decisions_truncated {
        " (only the window's newest 20000 decisions were read)"
    } else {
        ""
    }
}

fn refusal_hint(code: &str) -> String {
    let lead = match code {
        "no_eligible_account" => {
            "No account could serve the models this consumer needs: see this report's route_blocks (holds, pool blocks) and credential_fences for their providers."
        }
        "not_available" => {
            "The models this consumer needs are not served by any provider the runner holds a usable credential for: check the runner's credentials and the consumer's allowed providers."
        }
        "credential_billing_exhausted" | "credential_unentitled" => {
            "Every credential serving these models is fenced: see this report's credential_fences."
        }
        "quota_exhausted" | "cooldown_active" | "backoff_active" => {
            "The models this consumer needs are walled: see this report's route_blocks."
        }
        "all_routes_inadequate" | "no_adequate_route" => {
            "No admissible model clears this consumer's demand: lower its iq/eq demand or admit a stronger model."
        }
        _ => "The consumer's requests are being refused.",
    };
    format!("{lead} route.explain {{\"decisionID\":...}} on a sample lists every rejected route.")
}

fn refusal_rate(evidence: &Evidence) -> Vec<Finding> {
    let mut by_consumer: BTreeMap<&str, Vec<&DiagnosticDecision>> = BTreeMap::new();
    for decision in &evidence.decisions {
        by_consumer
            .entry(&decision.consumer)
            .or_default()
            .push(decision);
    }
    by_consumer
        .into_iter()
        .filter_map(|(consumer, decisions)| {
            let refused: Vec<&DiagnosticDecision> = decisions
                .iter()
                .copied()
                .filter(|decision| decision.selected_model.is_none())
                .collect();
            if decisions.len() < REFUSAL_MIN_DECISIONS || refused.len() * 2 <= decisions.len() {
                return None;
            }
            let mut codes: BTreeMap<&str, u64> = BTreeMap::new();
            for decision in &refused {
                *codes
                    .entry(decision.refusal_code.as_deref().unwrap_or("unknown"))
                    .or_default() += 1;
            }
            let top_code = codes
                .iter()
                .max_by(|left, right| left.1.cmp(right.1).then_with(|| right.0.cmp(left.0)))
                .map(|(code, _)| *code)
                .unwrap_or("unknown");
            let by_code = codes
                .iter()
                .map(|(code, count)| format!("{code}={count}"))
                .collect::<Vec<_>>()
                .join(", ");
            Some(Finding {
                check: CHECK_REFUSAL_RATE,
                key: format!("consumer:{consumer}"),
                severity: if refused.len() == decisions.len() {
                    Severity::Error
                } else {
                    Severity::Warning
                },
                count: refused.len() as u64,
                first_seen_ms: refused.first().map_or(0, |decision| decision.created_at),
                last_seen_ms: refused.last().map_or(0, |decision| decision.created_at),
                summary: clip(
                    &format!(
                        "{consumer}: {} of {} decisions in the window were refusals; by code: {by_code}{}",
                        refused.len(),
                        decisions.len(),
                        truncation_note(evidence),
                    ),
                    MAX_SUMMARY_CHARS,
                ),
                samples: refused
                    .iter()
                    .rev()
                    .take(MAX_SAMPLES)
                    .map(|decision| {
                        json!({
                            "decision_id": decision.id,
                            "created_at_ms": decision.created_at,
                            "code": decision.refusal_code,
                            "iq": decision.iq,
                        })
                    })
                    .collect(),
                hint: refusal_hint(top_code),
            })
        })
        .collect()
}

// ---------------------------------------------------------------------------
// empty_candidate_sets
// ---------------------------------------------------------------------------

/// The model (`provider/model`) of one recorded adequate candidate. The
/// selection records a candidate as `provider/model` or
/// `provider/model:variant`, and a model id may itself contain a colon, so the
/// catalog's model keys decide which reading is meant.
fn candidate_model<'a>(candidate: &'a str, models: &BTreeSet<String>) -> &'a str {
    if models.contains(candidate) {
        return candidate;
    }
    candidate
        .rsplit_once(':')
        .map(|(model, _variant)| model)
        .filter(|model| models.contains(*model))
        .unwrap_or(candidate)
}

/// The distinct models that could have served a decision: the selected one
/// and every other route that cleared the quality gate. Empty for a refusal.
fn adequate_models<'a>(
    decision: &'a DiagnosticDecision,
    models: &BTreeSet<String>,
) -> BTreeSet<&'a str> {
    let Some(selected) = decision.selected_model.as_deref() else {
        return BTreeSet::new();
    };
    std::iter::once(selected)
        .chain(
            decision
                .also_adequate
                .iter()
                .map(|other| candidate_model(other, models)),
        )
        .collect()
}

fn iq_band(iq: Option<f64>) -> String {
    match iq.filter(|iq| iq.is_finite()) {
        Some(iq) => {
            let low = (iq / IQ_BAND_WIDTH).floor() * IQ_BAND_WIDTH;
            format!("iq{low:.0}-{:.0}", low + IQ_BAND_WIDTH - 1.0)
        }
        None => "iq_unset".to_owned(),
    }
}

fn empty_candidate_sets(evidence: &Evidence) -> Vec<Finding> {
    // A head's model pin names one model on purpose, so it is no sign of a
    // thin candidate set.
    let mut groups: BTreeMap<(&str, String), Vec<(&DiagnosticDecision, BTreeSet<&str>)>> =
        BTreeMap::new();
    for decision in evidence
        .decisions
        .iter()
        .filter(|decision| !decision.pinned)
    {
        groups
            .entry((&decision.consumer, iq_band(decision.iq)))
            .or_default()
            .push((
                decision,
                adequate_models(decision, &evidence.catalog_models),
            ));
    }
    groups
        .into_iter()
        .filter_map(|((consumer, band), decisions)| {
            let thin: Vec<&(&DiagnosticDecision, BTreeSet<&str>)> = decisions
                .iter()
                .filter(|(_, models)| models.len() <= 1)
                .collect();
            let (latest, latest_models) = decisions.last()?;
            let newest_thin = thin.last()?;
            let single_models: BTreeSet<&str> = thin
                .iter()
                .filter_map(|(_, models)| models.iter().next().copied())
                .collect();
            let none = thin.iter().filter(|(_, models)| models.is_empty()).count();
            let mut sets = Vec::new();
            if thin.len() > none {
                sets.push(format!(
                    "{} had one adequate model ({})",
                    thin.len() - none,
                    single_models.iter().copied().collect::<Vec<_>>().join(", ")
                ));
            }
            if none > 0 {
                sets.push(format!("{none} had none"));
            }
            Some(Finding {
                check: CHECK_EMPTY_CANDIDATE_SETS,
                key: format!("consumer:{consumer}/{band}"),
                // The group's latest decision in the window had no adequate
                // model at all: the consumer was already stopped, not just
                // one wall away from it.
                severity: if latest_models.is_empty() {
                    Severity::Error
                } else {
                    Severity::Warning
                },
                count: thin.len() as u64,
                first_seen_ms: thin.first().map_or(latest.created_at, |(decision, _)| decision.created_at),
                last_seen_ms: newest_thin.0.created_at,
                summary: clip(
                    &format!(
                        "{consumer} at {band}: of {} decisions in the window, {}; a single wall stops these requests{}",
                        decisions.len(),
                        sets.join(" and "),
                        truncation_note(evidence),
                    ),
                    MAX_SUMMARY_CHARS,
                ),
                samples: thin
                    .iter()
                    .rev()
                    .take(MAX_SAMPLES)
                    .map(|(decision, models)| {
                        json!({
                            "consumer": decision.consumer,
                            "iq": decision.iq,
                            "remaining_model": models.iter().next(),
                            "decision_id": decision.id,
                            "created_at_ms": decision.created_at,
                        })
                    })
                    .collect(),
                hint: "Give these requests a second model: add a credential or provider that serves another model clearing this band, widen the consumer's allowed providers, or lower its iq demand.".to_owned(),
            })
        })
        .collect()
}

// ---------------------------------------------------------------------------
// Admission and the wire
// ---------------------------------------------------------------------------

/// Who may read the diagnosis: a head route (a route bound under an agent
/// session's scope, owned by a verified agent host) and a flow scope (a
/// route bound under a scope the daemon stamped with a flow id from an
/// authorized scope owner). Everyone else is refused, including unscoped
/// module routes and the operator's direct routes, which have their own
/// operator ops.
pub(crate) fn admit(caller: &routing_v1::Caller) -> Result<(), String> {
    let refused = || {
        format!(
            "{OP} is served only to head routes and flow scopes; principal '{}' on this route is neither",
            caller.principal
        )
    };
    if !caller.binding_is_current() {
        return Err(refused());
    }
    let Some(scope) = caller.scope_authority.as_ref() else {
        return Err(refused());
    };
    if scope.flow_id.is_some() && scope.owner_authorized {
        return Ok(());
    }
    let head_session = scope.kind == subc_protocol::scope::ScopeKind::Head
        && scope.flow_id.is_none()
        && scope.run_id.is_none()
        && scope
            .owner
            .strip_prefix("reserved:")
            .is_some_and(routing_v1::consumers::provides_agent_host);
    if head_session {
        Ok(())
    } else {
        Err(refused())
    }
}

/// The operations a flow-scoped route may call. Routing declares
/// `flow-scopes/v1` only so flows can read this diagnosis; its other
/// operations have not been reviewed for flow behaviour (a flow must never
/// act as its owner agent), so they stay closed to flow scopes until they
/// are reviewed and added here.
pub(crate) const FLOW_SCOPE_OPS: &[&str] = &[OP];

/// The refusal code for an operation outside [`FLOW_SCOPE_OPS`] called under
/// a flow scope. Basal treats it as final and never retries the call.
pub(crate) const FLOW_SCOPE_NOT_SUPPORTED: &str = "flow_scope_not_supported";

/// The refusal a flow-scoped route gets for an operation outside
/// [`FLOW_SCOPE_OPS`]. A route is flow-scoped when the daemon stamped its
/// scope with a flow id; any other route, scoped or not, gets `None` and is
/// served as before.
pub(crate) fn flow_route_refusal(op: &str, caller: &routing_v1::Caller) -> Option<ErrorBody> {
    caller.scope_authority.as_ref()?.flow_id.as_ref()?;
    (!FLOW_SCOPE_OPS.contains(&op)).then(|| flow_scope_refusal(op))
}

fn flow_scope_refusal(op: &str) -> ErrorBody {
    ErrorBody::new(
        FLOW_SCOPE_NOT_SUPPORTED,
        format!(
            "{op} does not run under a flow scope; flows may call: {}",
            FLOW_SCOPE_OPS.join(", ")
        ),
    )
    .with_detail(json!({ "op": op, "allowed_ops": FLOW_SCOPE_OPS }))
}

#[cfg(test)]
fn parse_request(body: &[u8]) -> Result<Request, String> {
    let request: Value = serde_json::from_slice(body)
        .map_err(|error| format!("{OP} request body is not JSON: {error}"))?;
    parse_params(&request)
}

fn parse_params(request: &Value) -> Result<Request, String> {
    match request.get("params") {
        None | Some(Value::Null) => Ok(Request::default()),
        Some(params) => serde_json::from_value::<Request>(params.clone())
            .map_err(|error| format!("{OP} params not decodable: {error}")),
    }
}

fn window_ms(request: &Request) -> Result<i64, String> {
    let window = request.window_ms.unwrap_or(DEFAULT_WINDOW_MS);
    if window == 0 || window > MAX_WINDOW_MS {
        return Err(format!(
            "{OP} window_ms must be between 1 and {MAX_WINDOW_MS} (seven days)"
        ));
    }
    Ok(window as i64)
}

/// Answer one `diagnostics.findings` request on its route.
pub(crate) async fn handle(
    frame: Frame,
    request: &Value,
    caller: &routing_v1::Caller,
    writer: &mpsc::Sender<Frame>,
    store: &SharedStore,
    config: &crate::config_overrides::LiveConfig,
    credentials: &crate::broca_credentials::SharedBrocaCredentials,
) -> Result<(), ModuleError> {
    let (ver, channel, epoch, corr) = (
        frame.header.ver,
        frame.header.channel,
        frame.header.epoch,
        frame.header.corr,
    );
    let reply = answer(request, caller, store, config, credentials);
    let (ty, body) = match reply {
        Ok(result) => (
            FrameType::Response,
            serde_json::to_vec(&json!({ "result": result })).map_err(ModuleError::Json)?,
        ),
        Err(error) => (
            FrameType::Error,
            serde_json::to_vec(&error).map_err(ModuleError::Json)?,
        ),
    };
    let response = Frame::build_with_version(
        ver,
        ty,
        Flags::new(false, Priority::Interactive, false),
        channel,
        epoch,
        corr,
        body,
    )
    .map_err(|error| ModuleError::Message(error.to_string()))?;
    send(writer, response).await
}

fn store_error(failure: StoreFailure) -> ErrorBody {
    failure.within(OP).body()
}

fn answer(
    request: &Value,
    caller: &routing_v1::Caller,
    store: &SharedStore,
    config: &crate::config_overrides::LiveConfig,
    credentials: &crate::broca_credentials::SharedBrocaCredentials,
) -> Result<Value, ErrorBody> {
    admit(caller).map_err(|message| ErrorBody::new("not_permitted", message))?;
    let request =
        parse_params(request).map_err(|message| ErrorBody::new("invalid_request", message))?;
    let window_ms =
        window_ms(&request).map_err(|message| ErrorBody::new("invalid_request", message))?;
    let now_ms = crate::now_ms() as i64;
    let mut evidence = Evidence::gather(store, now_ms, window_ms).map_err(store_error)?;
    evidence.unmapped_logins = credentials.lock().ok().and_then(|credentials| {
        let (_, listed_at) = credentials.listing_version()?;
        credentials
            .listing_is_fresh(now_ms as u64)
            .then(|| (listed_at as i64, credentials.unmapped_logins().to_vec()))
    });
    let presence = config
        .model_config_presence(store, Some(credentials))
        .map_err(store_error)?;
    evidence.dormant_model_keys = presence.dormant_keys;
    evidence.manual_upsert_model_keys = presence.manual_upsert_keys.into_iter().collect();
    evidence.missing_model_choices = presence.missing_choices;
    evidence.unscored_reachable_models =
        crate::unscored_reachable::findings(store, config, credentials, &evidence.fences, now_ms)
            .map_err(store_error)?;
    Ok(report(&evidence, now_ms, window_ms))
}

#[cfg(test)]
mod tests {
    #[test]
    fn unscored_admissible_model_vector_matches_bytes() {
        let mut evidence = empty();
        evidence
            .unscored_admissible_models
            .push(striatum_store::UnscoredAdmissibleModel {
                model: "synthetic-lab/ungraded-model".into(),
                first_seen_ms: 1_799_999_990_000,
                last_seen_ms: 1_799_999_999_000,
            });
        let reply = json!({"result": report(&evidence, 1_800_000_000_000, 60_000)});
        let mut bytes = serde_json::to_vec_pretty(&reply).unwrap();
        bytes.push(b'\n');
        assert_eq!(bytes, include_bytes!("../fixtures/contracts/diagnostics-findings-v1/reply-routing-unscored-admissible-model.json"));
    }
    use super::*;

    const NOW: i64 = 1_800_000_000_000;
    const MINUTE: i64 = 60_000;

    #[test]
    fn signed_out_finding_describes_sign_in_not_a_refused_key() {
        let findings = credential_fences(
            &[CredentialEntitlementFence {
                provider_id: "provider".into(),
                credential_id: "oauth".into(),
                code: "signed_out".into(),
                listing_fingerprint: None,
                observed_at_ms: NOW,
                console_credit_micros_at_refusal: None,
            }],
            &Default::default(),
            &[],
            NOW,
        );
        assert_eq!(findings[0].samples[0]["kind"], "sign_in");
        assert!(findings[0].hint.contains("Sign in"));
        assert!(!findings[0].hint.contains("refused"));
        assert!(!findings[0].summary.contains("entitlement"));
    }

    fn empty() -> Evidence {
        Evidence {
            dormant_model_keys: Vec::new(),
            manual_upsert_model_keys: BTreeSet::new(),
            missing_model_choices: Vec::new(),
            catalog_version: None,
            unscored_admissible_models: Vec::new(),
            unscored_reachable_models: Vec::new(),
            unmapped_logins: None,
            fences: Vec::new(),
            route_walls: Vec::new(),
            model_retirements: Vec::new(),
            holds: Vec::new(),
            account_blocks: Vec::new(),
            key_walls: Vec::new(),
            login_blocks: Vec::new(),
            decisions: Vec::new(),
            decisions_truncated: false,
            catalog_models: BTreeSet::new(),
            quota: crate::account_quota::AccountQuotaState::default(),
        }
    }

    #[test]
    fn dormant_model_findings_name_config_keys_and_catalog_version() {
        let scratch = cortexkit_test_support::ScratchDir::new("dormant-model-findings");
        let path = scratch.join("routing.jsonc");
        crate::test_config::write(
            &path,
            json!({"models": {
                "p/stale": {"elo": 1500}, "p/policy-only": {"pin_only": true}
            }})
            .to_string(),
        )
        .unwrap();
        let config = crate::config_overrides::live_config(&path);
        let mut evidence = empty();
        evidence.catalog_version = Some(42);
        evidence.dormant_model_keys = config.dormant_model_keys(&[]);
        evidence.manual_upsert_model_keys.insert("p/stale".into());
        let rows = findings(&evidence, CHECK_DORMANT_MODEL_CONFIG);
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0]["key"], "models.p/policy-only");
        assert_eq!(rows[1]["key"], "models.p/stale");
        for row in rows {
            assert_eq!(row["severity"], "warning");
            assert_eq!(row["samples"][0]["config_key"], row["key"]);
            assert_eq!(row["samples"][0]["catalog_version"], 42);
            assert_eq!(
                row["samples"][0]["manual_upsert"],
                row["key"] == "models.p/stale"
            );
            assert!(row["summary"]
                .as_str()
                .unwrap()
                .contains(row["key"].as_str().unwrap()));
        }
        let manual = findings(&evidence, CHECK_DORMANT_MODEL_CONFIG);
        assert!(manual[1]["summary"]
            .as_str()
            .unwrap()
            .contains("manual upsert"));
        assert!(manual[1]["summary"]
            .as_str()
            .unwrap()
            .contains("the settings still apply to it"));
        let facts = ["stale", "policy-only"].map(|model| {
            serde_json::from_value(json!({
                "providerID": "p", "modelID": model,
                "scores": {"elo": 1000, "eq": 1000, "speed": 0}, "confidence": "curated"
            }))
            .unwrap()
        });
        evidence.dormant_model_keys = config.dormant_model_keys(&facts);
        assert!(findings(&evidence, CHECK_DORMANT_MODEL_CONFIG).is_empty());
    }

    #[test]
    fn a_task_without_a_usable_model_comes_before_an_order_that_goes_on() {
        let mut evidence = empty();
        evidence.missing_model_choices = [
            ("order.ladder", "order", false),
            ("fixed.pin", "fixed", true),
        ]
        .map(
            |(setting, consumer, stops)| crate::config_overrides::MissingChoice {
                setting: format!("consumers.{setting}"),
                consumer: consumer.into(),
                model: "p/gone".into(),
                stops,
            },
        )
        .into();
        let rows = findings(&evidence, CHECK_MISSING_MODEL_CHOICE);
        assert_eq!(rows[0]["severity"], "error");
        assert_eq!(rows[0]["samples"][0]["config_key"], "consumers.fixed.pin");
        let summary = rows[0]["summary"].as_str().unwrap();
        assert!(
            summary.contains("requests of fixed are refused"),
            "{summary}"
        );
        assert_eq!(rows[1]["severity"], "warning");
        let summary = rows[1]["summary"].as_str().unwrap();
        assert!(summary.contains("goes on to the next model"), "{summary}");
    }

    fn findings(evidence: &Evidence, check: &str) -> Vec<Value> {
        report(evidence, NOW, DEFAULT_WINDOW_MS as i64)["findings"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|finding| finding["check"] == check)
            .cloned()
            .collect()
    }

    fn fence(
        provider: &str,
        credential: &str,
        code: &str,
        age_ms: i64,
    ) -> CredentialEntitlementFence {
        CredentialEntitlementFence {
            provider_id: provider.into(),
            credential_id: credential.into(),
            code: code.into(),
            listing_fingerprint: None,
            observed_at_ms: NOW - age_ms,
            console_credit_micros_at_refusal: None,
        }
    }

    fn decision(
        id: &str,
        consumer: &str,
        at: i64,
        selected: Option<&str>,
        also: &[&str],
        code: Option<&str>,
        iq: Option<f64>,
    ) -> DiagnosticDecision {
        DiagnosticDecision {
            id: id.into(),
            created_at: at,
            consumer: consumer.into(),
            selected_model: selected.map(str::to_owned),
            iq,
            also_adequate: also.iter().map(|other| (*other).to_owned()).collect(),
            pinned: false,
            refusal_code: code.map(str::to_owned),
        }
    }

    #[test]
    fn a_clean_routing_module_reports_no_finding() {
        let reply = report(&empty(), NOW, 21_600_000);
        assert_eq!(
            reply,
            json!({"generated_at_ms": NOW, "window_ms": 21_600_000, "findings": []})
        );
    }

    #[test]
    fn credential_fences_name_every_fence_and_turn_error_after_an_hour() {
        let mut evidence = empty();
        evidence.fences = vec![
            fence(
                "inception",
                "apikey:inception:main",
                "billing_exhausted",
                2 * 60 * MINUTE,
            ),
            fence("xai", "apikey:xai:work", "ENTITLEMENT_ERROR", 10 * MINUTE),
        ];
        let found = findings(&evidence, CHECK_CREDENTIAL_FENCES);
        assert_eq!(found.len(), 2, "{found:?}");
        // The older fence is an error and sorts first.
        assert_eq!(found[0]["key"], "inception/apikey:inception:main");
        assert_eq!(found[0]["severity"], "error");
        assert_eq!(found[0]["samples"][0]["code"], "billing_exhausted");
        assert_eq!(found[0]["samples"][0]["kind"], "billing");
        assert_eq!(found[0]["samples"][0]["age_ms"], 2 * 60 * MINUTE);
        assert!(found[0]["hint"]
            .as_str()
            .unwrap()
            .contains("ck striatum fences clear apikey:inception:main"));
        assert_eq!(found[1]["key"], "xai/apikey:xai:work");
        assert_eq!(found[1]["severity"], "warning");
        assert_eq!(found[1]["samples"][0]["kind"], "entitlement");
        assert!(findings(&empty(), CHECK_CREDENTIAL_FENCES).is_empty());
    }

    fn wall(route: &str, model: &str) -> DiagnosticRouteWall {
        DiagnosticRouteWall {
            route_key: route.into(),
            capacity_key: model.into(),
            provider_id: model.split('/').next().unwrap().into(),
            model_id: model.split('/').nth(1).unwrap().into(),
            cooldown_until: None,
            quota_exhausted_until: None,
            failure_backoff_until: None,
            failure_backoff_reason: None,
            last_error: None,
            last_error_at: None,
            wall_class: None,
        }
    }

    #[test]
    fn route_blocks_name_walls_holds_pool_blocks_and_key_walls_standing_now() {
        let mut evidence = empty();
        let mut long = wall("inception/mercury-3", "inception/mercury-3");
        long.quota_exhausted_until = Some((NOW + 60 * MINUTE) as f64);
        long.last_error = Some("429 quota window exhausted".into());
        long.last_error_at = Some(NOW - 20 * MINUTE);
        let mut variant = wall("inception/mercury-3/high", "inception/mercury-3");
        variant.cooldown_until = Some((NOW + 5 * MINUTE) as f64);
        let mut short = wall("openai/gpt-x", "openai/gpt-x");
        short.failure_backoff_until = Some((NOW + 5 * MINUTE) as f64);
        short.failure_backoff_reason = Some("terminal send failure".into());
        evidence.route_walls = vec![long, variant, short];
        evidence.holds = vec![DiagnosticAccountHold {
            provider: "anthropic".into(),
            account_id: "work".into(),
            credential_id: "oauth:anthropic:work".into(),
            basis: "reset_soon".into(),
            reset_at: NOW + 2 * MINUTE,
            retry_after_s: 90,
            created_at: NOW - 30_000,
        }];
        let block = |id: &str, reset_ms: i64, pool: Option<&str>| DiagnosticAccountBlock {
            fence_id: id.into(),
            provider: "anthropic".into(),
            account_id: "home".into(),
            pool_key_json: pool.map(str::to_owned),
            fence_json: json!({
                "account_id": "home", "observed_at_ms": NOW - MINUTE,
                "reset": {"kind": "at", "at_ms": reset_ms}, "source": "reading",
            })
            .to_string(),
            source: "reading".into(),
            observed_at: NOW - MINUTE,
            created_at: NOW - MINUTE,
        };
        evidence.account_blocks = vec![
            block(
                "standing",
                NOW + 3 * 60 * MINUTE,
                Some(r#"{"window_minutes":10080,"scope":{"kind":"every_model"},"name":null}"#),
            ),
            // Its reset passed: the next admission clears it, so it blocks nothing.
            block("lapsed", NOW - MINUTE, None),
        ];
        evidence.key_walls = vec![DiagnosticKeyWall {
            provider: "anthropic-platform".into(),
            credential_id: "apikey:anthropic:team".into(),
            walled_until: Some(NOW + 30 * MINUTE),
            wall_reason: Some("billing".into()),
            cooldown_until: None,
            cooldown_reason: None,
            updated_at: NOW - MINUTE,
        }];
        let found = findings(&evidence, CHECK_ROUTE_BLOCKS);
        let keys: Vec<&str> = found.iter().map(|f| f["key"].as_str().unwrap()).collect();
        assert_eq!(
            keys,
            [
                "route:inception/mercury-3",
                "hold:anthropic/work",
                "key_wall:anthropic-platform/apikey:anthropic:team",
                "pool_block:anthropic/home/10080m/every_model",
                "route:openai/gpt-x",
            ],
            "{found:#?}"
        );
        let mercury = &found[0];
        assert_eq!(mercury["severity"], "error", "blocked 80 minutes in all");
        assert_eq!(mercury["count"], 2);
        assert_eq!(mercury["first_seen_ms"], NOW - 20 * MINUTE);
        assert_eq!(mercury["samples"][0]["reason"], "quota_exhausted");
        assert_eq!(mercury["samples"][0]["retry_after_ms"], 60 * MINUTE);
        assert_eq!(mercury["samples"][0]["expires_at_ms"], NOW + 60 * MINUTE);
        assert_eq!(mercury["samples"][1]["reason"], "cooldown_active");
        assert!(mercury["hint"]
            .as_str()
            .unwrap()
            .contains("route.clear_cooldown {\"routeKey\":\"inception/mercury-3\"}"));
        let gpt = found.last().unwrap();
        assert_eq!(gpt["severity"], "warning", "a five-minute backoff");
        assert_eq!(gpt["samples"][0]["reason"], "backoff_active");
        assert_eq!(gpt["samples"][0]["detail"], "terminal send failure");
        assert_eq!(found[1]["samples"][0]["retry_after_s"], 90);
        assert_eq!(found[1]["samples"][0]["reason"], "reset_soon");
        assert_eq!(
            found[3]["samples"][0]["expires_at_ms"],
            NOW + 3 * 60 * MINUTE
        );

        let mut clean = empty();
        clean.account_blocks = vec![block("lapsed", NOW - MINUTE, None)];
        assert!(findings(&clean, CHECK_ROUTE_BLOCKS).is_empty());
    }

    #[test]
    fn refusal_rate_names_consumers_whose_decisions_were_mostly_refused() {
        let mut evidence = empty();
        let refused = |id: &str, consumer: &str, at: i64, code: &str| {
            decision(id, consumer, at, None, &[], Some(code), Some(40.0))
        };
        let served = |id: &str, consumer: &str, at: i64| {
            decision(
                id,
                consumer,
                at,
                Some("p/m"),
                &["q/n", "r/o"],
                None,
                Some(40.0),
            )
        };
        evidence.decisions = vec![
            // mason: three of four refused.
            refused("m1", "mason", NOW - 50 * MINUTE, "no_eligible_account"),
            served("m2", "mason", NOW - 40 * MINUTE),
            refused("m3", "mason", NOW - 30 * MINUTE, "not_available"),
            refused("m4", "mason", NOW - 20 * MINUTE, "no_eligible_account"),
            // flow: every decision refused.
            refused(
                "f1",
                "flow",
                NOW - 15 * MINUTE,
                "credential_billing_exhausted",
            ),
            refused(
                "f2",
                "flow",
                NOW - 14 * MINUTE,
                "credential_billing_exhausted",
            ),
            refused(
                "f3",
                "flow",
                NOW - 13 * MINUTE,
                "credential_billing_exhausted",
            ),
            // sidekick: one of four refused.
            refused("s1", "sidekick", NOW - 12 * MINUTE, "not_available"),
            served("s2", "sidekick", NOW - 11 * MINUTE),
            served("s3", "sidekick", NOW - 10 * MINUTE),
            served("s4", "sidekick", NOW - 9 * MINUTE),
            // lab: refused, but too few decisions to call a pattern.
            refused("l1", "lab", NOW - 8 * MINUTE, "not_available"),
            refused("l2", "lab", NOW - 7 * MINUTE, "not_available"),
        ];
        let found = findings(&evidence, CHECK_REFUSAL_RATE);
        assert_eq!(found.len(), 2, "{found:#?}");
        assert_eq!(found[0]["key"], "consumer:flow");
        assert_eq!(found[0]["severity"], "error");
        assert_eq!(found[0]["count"], 3);
        assert!(found[0]["hint"]
            .as_str()
            .unwrap()
            .contains("credential_fences"));
        let mason = &found[1];
        assert_eq!(mason["key"], "consumer:mason");
        assert_eq!(mason["severity"], "warning");
        assert_eq!(mason["count"], 3);
        assert_eq!(mason["first_seen_ms"], NOW - 50 * MINUTE);
        assert_eq!(mason["last_seen_ms"], NOW - 20 * MINUTE);
        let summary = mason["summary"].as_str().unwrap();
        assert!(summary.contains("3 of 4"), "{summary}");
        assert!(
            summary.contains("no_eligible_account=2, not_available=1"),
            "{summary}"
        );
        assert_eq!(mason["samples"][0]["decision_id"], "m4", "newest first");
        assert_eq!(mason["samples"][0]["code"], "no_eligible_account");

        let mut clean = empty();
        clean.decisions = (0..5)
            .map(|n| served(&format!("c{n}"), "mason", NOW - n * MINUTE))
            .collect();
        assert!(findings(&clean, CHECK_REFUSAL_RATE).is_empty());
    }

    #[test]
    fn empty_candidate_sets_name_bands_where_one_model_or_none_could_serve() {
        let mut evidence = empty();
        evidence.catalog_models = ["p/m", "q/n", "ollama/qwen3:32b"]
            .into_iter()
            .map(str::to_owned)
            .collect();
        let mut pinned = decision(
            "pin",
            "mason",
            NOW - 9 * MINUTE,
            Some("p/m"),
            &[],
            None,
            Some(20.0),
        );
        pinned.pinned = true;
        evidence.decisions = vec![
            // mason at iq 40-49: one decision had a single model (its other
            // adequate route is another variant of the same model), then a
            // healthy one.
            decision(
                "a",
                "mason",
                NOW - 30 * MINUTE,
                Some("p/m"),
                &["p/m:high"],
                None,
                Some(45.0),
            ),
            decision(
                "b",
                "mason",
                NOW - 20 * MINUTE,
                Some("p/m"),
                &["q/n"],
                None,
                Some(47.0),
            ),
            // athena at iq 60-69: the latest decision had no model at all.
            decision(
                "c",
                "athena",
                NOW - 10 * MINUTE,
                Some("q/n"),
                &[],
                None,
                Some(62.0),
            ),
            decision(
                "d",
                "athena",
                NOW - 5 * MINUTE,
                None,
                &[],
                Some("quota_exhausted"),
                Some(61.0),
            ),
            // sidekick: a model id containing a colon is still a second model.
            decision(
                "e",
                "sidekick",
                NOW - 4 * MINUTE,
                Some("p/m"),
                &["ollama/qwen3:32b"],
                None,
                Some(30.0),
            ),
            // A head's pin names one model on purpose.
            pinned,
        ];
        let found = findings(&evidence, CHECK_EMPTY_CANDIDATE_SETS);
        let keys: Vec<&str> = found.iter().map(|f| f["key"].as_str().unwrap()).collect();
        assert_eq!(
            keys,
            ["consumer:athena/iq60-69", "consumer:mason/iq40-49"],
            "{found:#?}"
        );
        let athena = &found[0];
        assert_eq!(athena["severity"], "error");
        assert_eq!(athena["count"], 2);
        assert_eq!(athena["samples"][0]["remaining_model"], Value::Null);
        assert_eq!(athena["samples"][1]["remaining_model"], "q/n");
        assert_eq!(athena["samples"][1]["iq"], 62.0);
        let mason = &found[1];
        assert_eq!(mason["severity"], "warning");
        assert_eq!(mason["count"], 1);
        assert_eq!(mason["samples"][0]["consumer"], "mason");
        assert_eq!(mason["samples"][0]["remaining_model"], "p/m");
        assert_eq!(mason["samples"][0]["decision_id"], "a");

        let mut clean = empty();
        clean.catalog_models = evidence.catalog_models.clone();
        clean.decisions = vec![decision(
            "z",
            "mason",
            NOW,
            Some("p/m"),
            &["q/n"],
            None,
            Some(45.0),
        )];
        assert!(findings(&clean, CHECK_EMPTY_CANDIDATE_SETS).is_empty());
    }

    #[test]
    fn the_reply_stays_under_64_kib_keeping_the_most_severe_findings() {
        let mut evidence = empty();
        evidence.fences = (0..2_000)
            .map(|n| {
                let age = if n < 10 { 2 * 60 * MINUTE } else { MINUTE };
                fence(
                    "provider",
                    &format!("credential-{n:04}-{}", "x".repeat(40)),
                    "billing_exhausted",
                    age,
                )
            })
            .collect();
        let reply = report(&evidence, NOW, DEFAULT_WINDOW_MS as i64);
        assert!(reply_bytes(&reply) < MAX_REPLY_BYTES);
        let kept = reply["findings"].as_array().unwrap();
        assert!(kept.len() > 10 && kept.len() < 2_000, "{}", kept.len());
        assert!(kept[..10]
            .iter()
            .all(|finding| finding["severity"] == "error"));
    }

    #[test]
    fn requests_take_an_optional_bounded_window_and_nothing_else() {
        let parse = |body: Value| {
            parse_request(&serde_json::to_vec(&body).unwrap()).and_then(|r| window_ms(&r))
        };
        assert_eq!(parse(json!({"method": OP})), Ok(DEFAULT_WINDOW_MS as i64));
        assert_eq!(
            parse(json!({"method": OP, "params": {}})),
            Ok(DEFAULT_WINDOW_MS as i64)
        );
        assert_eq!(
            parse(json!({"method": OP, "params": {"window_ms": 60_000}})),
            Ok(60_000)
        );
        assert!(parse(json!({"method": OP, "params": {"window_ms": 0}})).is_err());
        assert!(parse(json!({"method": OP, "params": {"window_ms": MAX_WINDOW_MS + 1}})).is_err());
        assert!(parse(json!({"method": OP, "params": {"since": 1}})).is_err());
    }
    #[test]
    fn subscription_quota_hold_finding_names_reset_and_no_top_up() {
        use crate::account_quota::{AccountQuotaState, RosterIdentity, VaultRoster};
        let reset = NOW + 7 * 24 * 60 * MINUTE;
        let reset_label = crate::account_selection::rfc3339(reset);
        let mut evidence = empty();
        evidence.fences = vec![fence("xai", "oauth:xai", "billing_exhausted", 10 * MINUTE)];
        let mut quota = AccountQuotaState::default();
        quota.roster = Some(VaultRoster {
            view: "vault-view-1".into(),
            fetched_at_ms: NOW - MINUTE,
            identities: vec![RosterIdentity {
                refresh_adapter: "xai".into(),
                account_id: "account-1".into(),
                credential_ids: vec!["oauth:xai".into()],
                active_credential_ids: vec!["oauth:xai".into()],
                first_seen_ms: NOW - MINUTE,
                plan_tier: None,
            }],
            grants: Vec::new(),
        });
        let entry = serde_json::json!({
            "provider": "grok",
            "apiProvider": "xai",
            "account": "account-1",
            "fetchedAt": crate::account_selection::rfc3339(NOW),
            "usage": {"primary": {"usedPercent": 100.0, "windowMinutes": 10080,
                "resetsAt": crate::account_selection::rfc3339(reset)}},
        });
        quota.readings.readings.insert(
            ("grok".into(), "account-1".into()),
            crate::account_quota::StoredReading {
                provider: "grok".into(),
                account_id: "account-1".into(),
                entry,
                received_at_ms: NOW,
                tombstoned_at_ms: None,
            },
        );
        evidence.quota = quota;
        let found = findings(&evidence, CHECK_CREDENTIAL_FENCES);
        assert_eq!(found.len(), 1, "{found:?}");
        let summary = found[0]["summary"].as_str().unwrap();
        assert!(
            summary.contains(&reset_label),
            "quota-hold summary names its reset: {summary}"
        );
        assert!(
            summary.contains("quota-held") && summary.contains("admits no probe"),
            "quota-hold summary says it is a hold with no probe: {summary}"
        );
        let hint = found[0]["hint"].as_str().unwrap();
        assert!(
            !hint.to_lowercase().contains("top up") && !hint.contains("paid balance"),
            "no top-up for a subscription: {hint}"
        );
        assert!(hint.contains(&reset_label), "hint names the reset: {hint}");
        assert_eq!(
            found[0]["samples"][0]["quota_hold"],
            serde_json::json!(true)
        );
        assert_eq!(
            found[0]["samples"][0]["reset_at_ms"],
            serde_json::json!(reset)
        );
    }
}
