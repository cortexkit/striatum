use super::*;
use striatum_core::accounts::eligibility::{
    evaluate_quota, general_window_fails_floor, inside_weekly_share, scope_check,
    whole_window_fails_floor, window_weight,
};
use striatum_core::accounts::quota_now::StatedWindow;
use striatum_core::accounts::types::model_matches_scope;

/// A report with no usable pool still has to stand as an undated blocker.
type WindowKey = (Option<PoolKey>, Option<String>);

#[derive(Clone, Copy)]
struct Evidence {
    name: Option<&'static str>,
    reset: Option<(u64, ResetsAtSource)>,
    blocks: bool,
    standing: bool,
    fresh: bool,
}

#[derive(Clone, Default)]
struct Observations {
    evidence: Vec<Evidence>,
    ambiguous: bool,
    fresh_ambiguity: bool,
}

#[derive(Clone, Default)]
pub(super) struct Windows(BTreeMap<WindowKey, Observations>);

impl Windows {
    pub(super) fn standing(
        &mut self,
        pool: Option<PoolKey>,
        name: Option<&'static str>,
        reset: Option<(u64, ResetsAtSource)>,
    ) {
        self.0
            .entry(key(pool, name))
            .or_default()
            .evidence
            .push(Evidence {
                name,
                reset,
                blocks: true,
                standing: true,
                fresh: true,
            });
    }

    fn reading_window(
        &mut self,
        pool: PoolKey,
        name: Option<&'static str>,
        reset: Option<(u64, ResetsAtSource)>,
        blocks: bool,
        fresh: bool,
    ) {
        let group = self.0.entry(key(Some(pool), name)).or_default();
        if !group.evidence.is_empty() {
            group.ambiguous = true;
            group.fresh_ambiguity |= fresh;
        }
        group.evidence.push(Evidence {
            name,
            reset,
            blocks,
            standing: false,
            fresh,
        });
    }

    pub(super) fn merge(&mut self, other: Self) {
        for (key, mut other) in other.0 {
            let group = self.0.entry(key).or_default();
            group.ambiguous |= other.ambiguous;
            group.fresh_ambiguity |= other.fresh_ambiguity;
            group.evidence.append(&mut other.evidence);
        }
    }

    pub(super) fn has_blocker(&self) -> bool {
        self.0
            .values()
            .any(|group| group.evidence.iter().any(|item| item.blocks))
    }

    pub(super) fn blocking(self) -> Vec<BlockingWindow<'static>> {
        self.0
            .into_values()
            .filter_map(|group| group.blocker())
            .collect()
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn read(
        &mut self,
        reading: &QuotaReading,
        usage: Option<&striatum_core::quota::Usage>,
        model: &str,
        family: ModelFamily,
        request_pool: Option<&str>,
        caller: CallerKind,
        now: i64,
        policy: &AllocatorPolicy,
        reserve_policy: &AllocatorPolicy,
        kept: f64,
        plan_only: bool,
    ) {
        let quota = evaluate_quota(Some(reading), model, caller, now, reserve_policy);
        let fresh = striatum_core::accounts::fresh_for_recovery(reading, now, policy);
        let reset = |at: ResetTime| {
            fresh
                .then(|| future(at.at_ms(), now, ResetsAtSource::Body))
                .flatten()
        };
        let floors: Vec<_> = policy
            .pool_floors
            .iter()
            .filter(|floor| floor.key.scope.applies_to(model, family))
            .collect();
        let applicable_pool = |name| {
            PoolKey {
                window_minutes: None,
                scope: PoolScope::EveryModel,
                name,
            }
            .applies_to(model, family, request_pool, &policy.model_pools)
        };
        // The allocator's general window view omits pool labels. Recover them
        // from the same Usage Limits reading, not from another account view.
        let named: Vec<_> = usage
            .into_iter()
            .flat_map(striatum_core::quota_extract::named_account_windows)
            .filter_map(|(name, raw)| {
                let name = name.map(str::to_owned);
                applicable_pool(name.clone())
                    .then(|| Some((name, quota_window(&raw)?)))
                    .flatten()
            })
            .collect();
        for (index, (id, window)) in reading
            .general_window_entries()
            .filter_map(|(id, window)| window.map(|window| (id, window)))
            .enumerate()
        {
            let name =
                limit_window::window_name(window.window_minutes, window.window_kind.as_deref());
            let pool = named
                .get(index)
                .filter(|(_, candidate)| candidate == window)
                .and_then(|(name, _)| name.clone());
            let key = PoolKey {
                window_minutes: Some(window.window_minutes),
                scope: PoolScope::EveryModel,
                name: pool,
            };
            let weight = quota.window_weights.get(index).cloned().unwrap_or_else(|| {
                window_weight(
                    id.into(),
                    window.into(),
                    reserve_for(id.into(), reserve_policy),
                    now,
                )
            });
            let active = window.resets_at.at_ms().is_none_or(|at| at > now);
            let used = if plan_only {
                window.measured()
            } else {
                window.used_percent
            };
            let full = used.is_finite() && used >= 100.0 && active;
            let whole_floor = active
                && reading.pool_windows.iter().flatten().any(|whole| {
                    whole.pool == key.name
                        && whole.window_minutes == window.window_minutes
                        && whole.used_percent == window.measured()
                        && floors.iter().any(|floor| {
                            whole_window_fails_floor(floor, whole, reading.observed_at_ms, now)
                        })
                });
            let blocks = if plan_only {
                full
            } else {
                full || (window.used_percent.is_finite()
                    && (0.0..=100.0).contains(&window.used_percent)
                    && weight.spendable <= 0.0)
                    || (id == GeneralWindow::SevenDay
                        && kept > 0.0
                        && inside_weekly_share(reading, window, kept, now))
                    || whole_floor
                    || floors
                        .iter()
                        .any(|floor| general_window_fails_floor(floor, window, now))
            };
            self.reading_window(key, name, reset(window.resets_at), blocks, fresh);
        }
        if !plan_only {
            for whole in reading.pool_windows.iter().flatten() {
                let pool = PoolKey {
                    window_minutes: Some(whole.window_minutes),
                    scope: PoolScope::EveryModel,
                    name: whole.pool.clone(),
                };
                let name = pool_name(Some(&pool));
                if self.0.contains_key(&key(Some(pool.clone()), name))
                    || !applicable_pool(pool.name.clone())
                {
                    continue;
                }
                if floors.iter().any(|floor| {
                    whole_window_fails_floor(floor, whole, reading.observed_at_ms, now)
                }) {
                    // This projection lacks the original reset. Do not borrow a
                    // time from a different window of the same length.
                    self.reading_window(pool, name, None, true, fresh);
                }
            }
        }
        let ScopedList::Listed(scoped) = &reading.scoped else {
            return;
        };
        for window in scoped
            .iter()
            .filter(|window| model_matches_scope(model, &window.scope_id))
        {
            let kind = is_month_window(None, Some(window.window_minutes)).then_some("monthly");
            let name = limit_window::window_name(window.window_minutes, kind);
            let key = PoolKey {
                window_minutes: Some(window.window_minutes),
                scope: PoolScope::Family(policy.family_for_scope(window).unwrap_or(family)),
                name: None,
            };
            let full = if plan_only {
                window.measured().is_finite()
                    && window.measured() >= 100.0
                    && window.resets_at.at_ms().is_none_or(|at| at > now)
            } else {
                !scope_check(model, &ScopedList::Listed(vec![window.clone()]), now).passes
                    || ((0.0..=100.0).contains(&window.used_percent)
                        && window_weight(
                            ApplicableWindow::FamilyScope,
                            StatedWindow::from(window),
                            reserve_for(ApplicableWindow::FamilyScope, reserve_policy),
                            now,
                        )
                        .spendable
                            <= 0.0)
            };
            self.reading_window(key, name, reset(window.resets_at), full, fresh);
        }
    }
}

fn key(mut pool: Option<PoolKey>, name: Option<&str>) -> WindowKey {
    if let Some(pool) = &mut pool {
        if name == Some("monthly") {
            pool.window_minutes = Some(MONTH_WINDOW_MINUTES);
        }
    }
    let distinct = pool
        .as_ref()
        .is_none_or(|pool| pool.window_minutes.is_none());
    (pool, name.filter(|_| distinct).map(str::to_owned))
}

impl Observations {
    fn blocker(self) -> Option<BlockingWindow<'static>> {
        if !self.evidence.iter().any(|item| item.blocks) {
            return None;
        }
        let unknown = Some(BlockingWindow::new("", None, None));
        let standing = self.evidence.iter().any(|item| item.standing);
        if self.fresh_ambiguity || (!standing && self.ambiguous) {
            return unknown;
        }
        let mut proved: Option<(&str, u64, ResetsAtSource)> = None;
        for item in self.evidence {
            if standing && !item.fresh {
                continue;
            }
            let (Some(name), Some((at, source))) = (item.name, item.reset) else {
                if item.blocks {
                    return unknown;
                }
                continue;
            };
            if proved.is_some_and(|(previous, reset, _)| previous != name || reset != at) {
                return unknown;
            }
            proved = Some((name, at, source));
        }
        proved
            .map(|(name, at, source)| BlockingWindow::new(name, Some(at), Some(source)))
            .or(unknown)
    }
}
