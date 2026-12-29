//! Per-account quota checks for cold work: the family scope check, the reserve
//! and the weight.

use super::decision::{
    AccountNote, AgeBand, ApplicableWindow, ExclusionReason, ScopedListState, WindowWeight,
};
use super::policy::PoolFloor;
use super::pools::PoolWindowReading;
use super::quota_now::{age_band, reading_now, reset_over, NextReset, StatedWindow};
use super::types::{
    AllocatorPolicy, CallerKind, EpochMs, ModelFamily, QuotaReading, QuotaWindow, ScopedList,
    ScopedWindow,
};

/// The shortest weighting horizon: one minute.
const MIN_HORIZON_HOURS: f64 = 1.0 / 60.0;

/// The scoped-window predicate for one requested model and account reading.
#[derive(Debug, Clone, PartialEq)]
pub struct ScopeCheck {
    pub list_state: ScopedListState,
    pub matched: bool,
    /// False when any applicable window reports finite exhaustion.
    pub passes: bool,
    /// All applicable windows with valid percentages contribute to the weight.
    pub weight_windows: Vec<ScopedWindow>,
    pub invalid: bool,
}

/// Match producer ids, not presentation titles. An unrelated scope does not
/// make the model's quota unknown: that model still draws on general windows.
/// A window whose reset has passed is open, whatever the reading says.
pub fn scope_check(model: &str, scoped: &ScopedList, now: EpochMs) -> ScopeCheck {
    let windows: &[ScopedWindow] = match scoped {
        ScopedList::Missing => &[],
        ScopedList::Listed(windows) => windows,
    };
    let list_state = match scoped {
        ScopedList::Missing => ScopedListState::Missing,
        ScopedList::Listed(windows) if windows.is_empty() => ScopedListState::ExplicitEmpty,
        ScopedList::Listed(_) => ScopedListState::Present,
    };
    let mut check = ScopeCheck {
        list_state,
        matched: false,
        passes: true,
        weight_windows: Vec::new(),
        invalid: false,
    };
    for window in windows
        .iter()
        .filter(|window| super::types::model_matches_scope(model, &window.scope_id))
    {
        check.matched = true;
        let used = window.used_percent;
        if used.is_finite() && used >= 100.0 && !reset_over(window.resets_at, now) {
            check.passes = false;
        } else if used.is_finite() && (0.0..=100.0).contains(&used) {
            check.weight_windows.push(window.clone());
        } else if used.is_finite() {
            check.invalid = true;
        }
    }
    check
}

/// Whether the entry's Fable scope reads exhausted in the full band: the
/// step-7 preference signal for direct Opus work.
pub fn fable_freshly_exhausted(
    reading: &QuotaReading,
    now: EpochMs,
    policy: &AllocatorPolicy,
) -> bool {
    let full = matches!(
        age_band(reading.observed_at_ms, now, policy),
        Ok((AgeBand::Full, _, _))
    );
    full && reading.error_class.is_none() && {
        matches!(&reading.scoped, ScopedList::Listed(windows) if windows.iter().any(|window| {
            policy.family_for_model(&window.scope_id) == ModelFamily::Fable
                && window.used_percent.is_finite()
                && window.used_percent >= 100.0
        }))
    }
}

/// Whether an account that nobody can measure right now may still be tried,
/// after every account with a usable reading. Usage Limits can fail to read an
/// account that works; only an error about the sign-in itself needs a person.
fn says_nothing(reason: &ExclusionReason) -> bool {
    match reason {
        ExclusionReason::EntryErrorClass { error_class } => {
            !reading_class_refuses_login(error_class)
        }
        ExclusionReason::StaleClassUnknown { class } => !reading_class_refuses_login(class),
        _ => reason.tier() == super::decision::ExclusionTier::QuotaUnknown,
    }
}

/// An error class indicating sign-in failure, not just an unreadable quota.
pub fn reading_class_refuses_login(class: &str) -> bool {
    class.starts_with("credential_") || class.starts_with("auth_")
}

/// The least room, in percent, that a reading of any age leaves on the windows
/// that count for `model`, or `None` when one of them is known to be closed.
/// Usage only grows until a window resets, so a window without room stays
/// closed until then, however old its reading is.
fn room_left(
    reading: &QuotaReading,
    model: &str,
    now: EpochMs,
    policy: &AllocatorPolicy,
) -> Option<f64> {
    let over = |window: StatedWindow| window.is_over(reading.observed_at_ms, now);
    let general = reading
        .required_windows()
        .into_iter()
        .filter_map(|id| Some((id, reading.window(id)?)))
        .map(|(id, window)| {
            (
                window.used_percent,
                reserve_for(id.into(), policy),
                over(window.into()),
            )
        });
    let scoped = match &reading.scoped {
        ScopedList::Listed(windows) => windows.as_slice(),
        ScopedList::Missing => &[],
    };
    let scoped = scoped
        .iter()
        .filter(|window| super::types::model_matches_scope(model, &window.scope_id))
        .map(|window| {
            (
                window.used_percent,
                policy.reserve_scoped,
                over(window.into()),
            )
        });
    general
        .chain(scoped)
        .filter(|(used, _, over)| used.is_finite() && !over)
        .try_fold(100.0, |room: f64, (used, reserve, _)| {
            (100.0 - used - reserve > 0.0).then(|| room.min(100.0 - used))
        })
}

/// `spendable / max(horizon_hours, 1/60)`. The horizon is the time the window
/// has left. The one-minute floor also covers a window that reports zero
/// minutes: it would otherwise divide by zero, and an exhausted one
/// (0 / 0 = NaN) would drop out of the minimum below instead of excluding the
/// account.
pub fn window_weight(
    window: ApplicableWindow,
    stated: StatedWindow,
    reserve: f64,
    now: EpochMs,
) -> WindowWeight {
    let left = stated.now(now);
    let spendable = (100.0 - left.used_percent - reserve).max(0.0);
    let horizon_hours = left.hours_left().max(MIN_HORIZON_HOURS);
    WindowWeight {
        window,
        used_percent: stated.used_percent,
        reserve,
        spendable,
        horizon_hours,
        weight: spendable / horizon_hours,
        reset_passed: left.reset == NextReset::Passed,
    }
}

/// The quota-side evaluation of one account for cold work.
#[derive(Debug, Clone)]
pub struct QuotaEval {
    /// Quota-unknown exclusions (step 6 "missing, degraded, too-old or clock-invalid").
    pub unknown: Vec<ExclusionReason>,
    /// Reserve-tier exclusions: scope exhausted, below reserve, below the Broca floor.
    pub reserve: Vec<ExclusionReason>,
    /// The `PolicyFloor` in `reserve` is the soft share a person prefers to
    /// leave, not a floor that work may never use.
    pub soft_floor: bool,
    /// The account's reading can't be used, but nothing says that the account
    /// is closed: the least room that the reading still allows for. Such an
    /// account serves only when no other can, and before any paid credit.
    pub last_resort: Option<f64>,
    pub scoped_list: Option<ScopedListState>,
    pub age_band: Option<AgeBand>,
    pub age_factor: Option<f64>,
    pub window_weights: Vec<WindowWeight>,
    /// Minimum window weight times the age factor, when every check passed.
    pub weight: Option<f64>,
    pub observed_at_ms: Option<EpochMs>,
}

impl QuotaEval {
    pub fn eligible(&self) -> bool {
        self.unknown
            .iter()
            .all(|reason| matches!(reason, ExclusionReason::QuotaMissing))
            && self.reserve.is_empty()
            && self.weight.is_some()
    }

    /// Eligible except for shares that are preferred to stay free: the Broca
    /// floor and the soft floor. Every other check (reserve, scope, policy
    /// floors, quota freshness) passed with a positive weight. Cold placement
    /// falls back to such an account only when no account leaves them free.
    pub fn eligible_below_preference(&self) -> bool {
        self.unknown
            .iter()
            .all(|reason| matches!(reason, ExclusionReason::QuotaMissing))
            && !self.reserve.is_empty()
            && self.reserve.iter().all(|reason| match reason {
                ExclusionReason::BelowBrocaFloor { .. } => true,
                ExclusionReason::PolicyFloor => self.soft_floor,
                _ => false,
            })
            && self.weight.is_some()
    }

    /// Only the soft floor keeps new work away.
    pub fn only_below_soft_floor(&self) -> bool {
        self.eligible_below_preference()
            && self
                .reserve
                .iter()
                .all(|reason| matches!(reason, ExclusionReason::PolicyFloor))
    }

    /// The fewest spendable points left on any of the account's windows: the
    /// window a run would hit first.
    pub fn headroom(&self) -> f64 {
        self.window_weights
            .iter()
            .map(|window| window.spendable)
            .fold(f64::INFINITY, f64::min)
    }

    pub fn write_note(&self, note: &mut AccountNote) {
        note.exclusions.extend(self.unknown.iter().cloned());
        note.exclusions.extend(self.reserve.iter().cloned());
        note.scoped_list = self.scoped_list;
        note.age_band = self.age_band;
        note.age_factor = self.age_factor;
        note.window_weights = self.window_weights.clone();
        note.weight = self.weight;
    }
}

/// Routing's reserve for a quota window. Callers with a producer-reported
/// window outside the known topology use the seven-day reserve.
pub fn reserve_for(window: ApplicableWindow, policy: &AllocatorPolicy) -> f64 {
    match window {
        ApplicableWindow::FiveHour => policy.reserve_five_hour,
        ApplicableWindow::SevenDay => policy.reserve_seven_day,
        ApplicableWindow::FamilyScope => policy.reserve_scoped,
        ApplicableWindow::Reported(_) => policy.reserve_seven_day,
    }
}

/// A hard floor applied to a window of the whole (possibly pooled) reading.
pub fn whole_window_fails_floor(
    floor: &PoolFloor,
    window: &PoolWindowReading,
    observed_at: Option<EpochMs>,
    now: EpochMs,
) -> bool {
    floor.key.name == window.pool
        && floor
            .key
            .window_minutes
            .is_none_or(|minutes| minutes == window.window_minutes)
        && observed_at
            .is_some_and(|at| at.saturating_add(i64::from(window.window_minutes) * 60_000) > now)
        && 100.0 - window.used_percent < floor.remaining_percent
}

/// An unnamed hard floor can also apply directly to a general quota window.
pub fn general_window_fails_floor(floor: &PoolFloor, window: &QuotaWindow, now: EpochMs) -> bool {
    floor.key.name.is_none()
        && floor.key.window_minutes == Some(window.window_minutes)
        && !reset_over(window.resets_at, now)
        && 100.0 - window.used_percent < floor.remaining_percent
}

/// Whether the weekly window has only the share reserved for personal chats.
pub fn inside_weekly_share(
    reading: &QuotaReading,
    week: &QuotaWindow,
    kept: f64,
    now: EpochMs,
) -> bool {
    let used = if StatedWindow::from(week).is_over(reading.observed_at_ms, now) {
        0.0
    } else {
        // Use the provider's measured usage, as model selection does.
        week.measured()
    };
    // Of a week that is used up nothing is left to keep: the limit itself
    // decides about that account.
    let left = 100.0 - used;
    left > 0.0 && left <= kept
}

/// Assess the timestamp and degradation disclosures shared by cold placement
/// and quota-only reads. Window, scope and reserve checks are left to the caller.
pub fn assess_reading(
    reading: Option<&QuotaReading>,
    now: EpochMs,
    policy: &AllocatorPolicy,
) -> QuotaEval {
    let judged = reading_now(reading.map(Into::into), now, policy);
    QuotaEval {
        unknown: judged.unknown,
        reserve: Vec::new(),
        soft_floor: false,
        last_resort: None,
        scoped_list: None,
        age_band: judged.age_band,
        age_factor: judged.age_factor,
        window_weights: Vec::new(),
        weight: None,
        observed_at_ms: reading.and_then(|reading| reading.observed_at_ms),
    }
}

/// Steps 3-5 for one account's reading: quota-unknown checks, the family
/// scope, reserve, Broca floor and weight.
pub fn evaluate_quota(
    reading: Option<&QuotaReading>,
    model: &str,
    caller: CallerKind,
    now: EpochMs,
    policy: &AllocatorPolicy,
) -> QuotaEval {
    let mut eval = assess_reading(reading, now, policy);
    let Some(reading) = reading else {
        // Absence is not exhaustion. A neutral allocation weight permits cold
        // work without inventing a measured window, headroom or timestamp.
        eval.weight = Some(1.0);
        return eval;
    };
    let windows: Vec<_> = reading.general_window_entries().collect();
    if windows.is_empty() {
        eval.unknown.insert(0, ExclusionReason::QuotaMissing);
    }
    for &(window, quota) in &windows {
        match quota {
            None => eval
                .unknown
                .push(ExclusionReason::GeneralWindowMissing { window }),
            Some(w) if !(w.used_percent.is_finite() && (0.0..=100.0).contains(&w.used_percent)) => {
                eval.unknown.push(ExclusionReason::InvalidPercent {
                    window: window.into(),
                })
            }
            Some(_) => {}
        }
    }
    let family = policy.family_for_model(model);
    let scope = scope_check(model, &reading.scoped, now);
    eval.scoped_list = Some(scope.list_state);
    if scope.invalid {
        eval.unknown.push(ExclusionReason::InvalidPercent {
            window: ApplicableWindow::FamilyScope,
        });
    }
    if !scope.passes {
        eval.reserve
            .push(ExclusionReason::ScopeExhausted { family });
    }
    // A reading with no window for this model, whose model draws only on
    // plan-covered pools the provider does not meter, is used exactly like
    // an account with no reading: quota unknown, neutral weight, no window
    // weights. Any other unknown reason (age, error, stale class) or a
    // reserve reason still keeps it out.
    if windows.is_empty()
        && eval.reserve.is_empty()
        && eval
            .unknown
            .iter()
            .all(|reason| matches!(reason, ExclusionReason::QuotaMissing))
        && super::unmetered::covered_by_included_pool(reading, model, &policy.model_pools)
    {
        eval.weight = Some(1.0);
        return eval;
    }
    if !eval.unknown.is_empty() {
        // Without figures routing can't see that a named pool is billed per
        // request, so a model that draws on one isn't tried.
        let draws_on_named_pool = crate::quota_extract::requires_account_pool(model)
            || policy
                .model_pools
                .iter()
                .any(|pool| model.starts_with(pool.model_prefix.as_str()));
        let figures = !windows.is_empty()
            || super::unmetered::covered_by_included_pool(reading, model, &policy.model_pools);
        if eval.unknown.iter().all(says_nothing) && (figures || !draws_on_named_pool) {
            eval.last_resort = room_left(reading, model, now, policy);
        }
        return eval;
    }

    let mut weights = Vec::new();
    for (window, quota) in windows {
        let w = quota.expect("checked above");
        let applicable = ApplicableWindow::from(window);
        let weight = window_weight(applicable, w.into(), reserve_for(applicable, policy), now);
        // The Broca floor was introduced as a wall: a Broca run was frozen to
        // its account and ended at the first `account_limit_exhausted`, so it
        // couldn't move between requests the way a plugin session can. It is
        // now a preference: the reason still
        // keeps the account out of normal scoring, but when no account clears
        // the floor, cold placement admits the one with the most headroom
        // (`eligible_below_preference`) rather than refusing every new run
        // while real quota remains.
        if caller == CallerKind::Broca && weight.spendable < policy.broca_floor_points {
            eval.reserve.push(ExclusionReason::BelowBrocaFloor {
                window,
                spendable: weight.spendable,
            });
        }
        weights.push(weight);
    }
    for window in &scope.weight_windows {
        weights.push(window_weight(
            ApplicableWindow::FamilyScope,
            window.into(),
            policy.reserve_scoped,
            now,
        ));
    }
    let min = weights
        .iter()
        .map(|w| w.weight)
        .fold(f64::INFINITY, f64::min);
    let weight = min * eval.age_factor.unwrap_or(0.0);
    if !(weight.is_finite() && weight > 0.0) {
        eval.reserve.push(ExclusionReason::BelowReserve {
            windows: weights
                .iter()
                .filter(|w| w.weight <= 0.0)
                .map(|w| w.window)
                .collect(),
        });
    } else {
        eval.weight = Some(weight);
    }
    eval.window_weights = weights;
    eval
}
