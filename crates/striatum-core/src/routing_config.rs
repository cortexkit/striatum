//! Routing score configuration for Elo capability facts and 0..100 caller demand.
//!
//! Capability facts use an open Elo scale. A request maps its 0..100 demand
//! against the strongest route it could receive before transient quota state is
//! considered, so exclusions and availability define the request's frontier but
//! quota pressure cannot silently rescale it. The operator can hold the Elo
//! axis at a fixed score below that frontier (`quality_at_100`).

use crate::model_facts::ModelScores;

/// Persisted scoring anchor for the default additive formula. Keep the legacy
/// anchor while that formula is the default; opt-in formulas carry their own.
pub const ANCHOR_VERSION: u32 = 5;

pub const DEFAULT_DEMAND_EXPONENT: f64 = 0.35;

/// Surplus (model iq minus demanded iq, both on the 0..100 demand scale) that
/// carries no over-qualification term. 40 keeps every request at demand 60 or
/// above untouched, because no route can sit more than 40 above it.
pub const DEFAULT_OVERQUALIFICATION_THRESHOLD: f64 = 40.0;
/// Surplus points beyond the threshold over which the term (plus `base`) doubles.
pub const DEFAULT_OVERQUALIFICATION_DOUBLING: f64 = 10.0;
/// Additive cost surcharge: at threshold + doubling the surcharge is `base`.
pub const DEFAULT_OVERQUALIFICATION_BASE: f64 = 0.05;
/// Leave cost-scaled routes unpenalized through 25 surplus points (model IQ
/// minus requested IQ, on the 0..100 demand scale).
pub const COST_SCALED_OVERQUALIFICATION_THRESHOLD: f64 = 25.0;
/// Measure excess capability in five-point surplus steps for cost scaling.
pub const COST_SCALED_OVERQUALIFICATION_STEP: f64 = 5.0;
/// Grow the cost-scaled factor by 1.5 per step to penalize excess capability.
pub const COST_SCALED_OVERQUALIFICATION_GROWTH: f64 = 1.5;
/// Cap the preference so a route at least 20 times cheaper can still win at
/// any surplus.
pub const MAX_COST_SCALED_OVERQUALIFICATION_FACTOR: f64 = 20.0;

#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub enum OverqualificationMode {
    #[default]
    Additive,
    CostScaled,
}

impl OverqualificationMode {
    /// Identify the formula used to interpret a persisted score, not its price
    /// inputs. Banked quota changes pressure, but leaves score semantics intact.
    pub const fn anchor_version(self) -> u32 {
        match self {
            Self::Additive => ANCHOR_VERSION,
            Self::CostScaled => 7,
        }
    }
}

/// Additive mode retains the configurable legacy term. Cost-scaled mode uses
/// a fixed curve as a fraction of economic cost, with the factor capped at 20
/// so a sufficiently cheaper high-capability route can still win.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct OverqualificationConfig {
    pub mode: OverqualificationMode,
    pub threshold: f64,
    pub doubling: f64,
    pub base: f64,
}

pub const DEFAULT_OVERQUALIFICATION: OverqualificationConfig = OverqualificationConfig {
    mode: OverqualificationMode::Additive,
    threshold: DEFAULT_OVERQUALIFICATION_THRESHOLD,
    doubling: DEFAULT_OVERQUALIFICATION_DOUBLING,
    base: DEFAULT_OVERQUALIFICATION_BASE,
};

impl Default for OverqualificationConfig {
    fn default() -> Self {
        DEFAULT_OVERQUALIFICATION
    }
}

impl OverqualificationConfig {
    /// Whether every parameter is usable. `base == 0` is valid and switches the
    /// term off.
    pub fn is_valid(&self) -> bool {
        self.threshold.is_finite()
            && self.threshold >= 0.0
            && self.doubling.is_finite()
            && self.doubling > 0.0
            && self.base.is_finite()
            && self.base >= 0.0
    }

    /// The term for a route `surplus` demand points above the request. Zero for
    /// an invalid configuration, so a bad value can never inflate every price.
    pub fn term(&self, surplus: f64) -> f64 {
        if self.mode == OverqualificationMode::CostScaled {
            if !surplus.is_finite() || surplus <= COST_SCALED_OVERQUALIFICATION_THRESHOLD {
                return 0.0;
            }
            return COST_SCALED_OVERQUALIFICATION_GROWTH
                .powf(
                    (surplus - COST_SCALED_OVERQUALIFICATION_THRESHOLD)
                        / COST_SCALED_OVERQUALIFICATION_STEP,
                )
                .min(MAX_COST_SCALED_OVERQUALIFICATION_FACTOR)
                - 1.0;
        }
        if !self.is_valid() || self.base == 0.0 || !surplus.is_finite() || surplus <= self.threshold
        {
            return 0.0;
        }
        self.base * ((2f64).powf((surplus - self.threshold) / self.doubling) - 1.0)
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct RoutingConfig {
    pub demand_exponent: f64,
    /// The Elo score that difficulty 100 stands for. `None` follows the
    /// strongest route the request could receive. See [`QualityScale`].
    pub quality_at_100: Option<f64>,
    pub overqualification: OverqualificationConfig,
    /// Whether automatic selection may use a route below the adequacy floor.
    pub allow_best_effort: bool,
    /// Whether this attempt serves a choice that names its models, such as a
    /// pin. Only then may admission use a model the catalog marks as an
    /// interruptible or regional variant. Off by default, so an automatic
    /// choice can't pick one by accident.
    pub admit_named_only: bool,
    /// Whether a pay-per-use route may only be picked when no route that a plan
    /// covers can do the job right now. Off in this library, so that a caller
    /// without settings compares routes by price alone; the module turns it on.
    pub paid_after_plans: bool,
    /// Whether this attempt leaves pay-per-use routes out, to find out what the
    /// plans can do without them. They still count for the quality bar.
    pub without_paid: bool,
}

impl Default for RoutingConfig {
    fn default() -> Self {
        DEFAULT_ROUTING_CONFIG
    }
}

pub const DEFAULT_ROUTING_CONFIG: RoutingConfig = RoutingConfig {
    demand_exponent: DEFAULT_DEMAND_EXPONENT,
    quality_at_100: None,
    overqualification: DEFAULT_OVERQUALIFICATION,
    allow_best_effort: true,
    admit_named_only: false,
    paid_after_plans: false,
    without_paid: false,
};

/// The default configuration with the over-qualification term switched off, for
/// tests of orderings the term is not about. Their fixtures put every route at
/// the request frontier and ask for a low demand, so every route carries the
/// same surcharge, which can lift them out of the effectively-free bucket and
/// bypass the bucket-only keys (abundance, adequacy) those tests exercise.
#[cfg(test)]
pub(crate) const ROUTING_CONFIG_WITHOUT_OVERQUALIFICATION: RoutingConfig = RoutingConfig {
    demand_exponent: DEFAULT_DEMAND_EXPONENT,
    quality_at_100: None,
    allow_best_effort: true,
    admit_named_only: false,
    paid_after_plans: false,
    without_paid: false,
    overqualification: OverqualificationConfig {
        mode: OverqualificationMode::Additive,
        threshold: DEFAULT_OVERQUALIFICATION_THRESHOLD,
        doubling: DEFAULT_OVERQUALIFICATION_DOUBLING,
        base: 0.0,
    },
};

/// The strongest quality scores among routes that pass request-specific static
/// admission. Transient quota and cooldown state is deliberately excluded.
/// This reports a fact about the routes. Bars and surpluses are measured
/// against [`QualityScale`], which a setting can hold below these scores.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub struct TopRoutableScores {
    pub elo: f64,
    pub eq: f64,
}

impl TopRoutableScores {
    pub fn include(&mut self, scores: ModelScores) {
        self.elo = self.elo.max(scores.elo);
        self.eq = self.eq.max(scores.eq);
    }
}

/// The scores that a demand of 100 stands for on each quality axis. Every bar,
/// panel floor and over-qualification surplus of one request uses this one
/// value, so they cannot disagree about how hard a demand is.
#[derive(Debug, Clone, Copy, PartialEq, serde::Serialize)]
pub struct QualityScale {
    pub elo: f64,
    pub eq: f64,
}

impl QualityScale {
    /// Follow the strongest scores, except that a configured `quality_at_100`
    /// holds the Elo axis at that score, so a stronger model joining the
    /// catalog doesn't make every existing demand harder. The setting never
    /// raises the scale above the strongest route: no route could then clear a
    /// demand of 100. A value that isn't a positive finite number is ignored,
    /// because it would lower every bar to nothing.
    pub fn for_request(strongest: TopRoutableScores, config: &RoutingConfig) -> Self {
        let elo = config
            .quality_at_100
            .filter(|score| score.is_finite() && *score > 0.0)
            .map_or(strongest.elo, |score| score.min(strongest.elo));
        Self {
            elo,
            eq: strongest.eq,
        }
    }
}

/// The scale and curve behind a decision's bars, stored in its score record
/// when `quality_at_100` is set. The strongest candidate no longer implies the
/// scale then, so without this record the bar could not be worked out:
/// `scale * (demand / 100) ^ demandExponent`.
#[derive(Debug, Clone, Copy, PartialEq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct QualityScaleRecord {
    #[serde(flatten)]
    pub scale: QualityScale,
    pub demand_exponent: f64,
}

impl QualityScaleRecord {
    /// `None` without the setting, which keeps those records unchanged.
    pub fn for_config(scale: QualityScale, config: &RoutingConfig) -> Option<Self> {
        config.quality_at_100.map(|_| Self {
            scale,
            demand_exponent: config.demand_exponent,
        })
    }
}

/// Convert caller demand into an absolute bar on an open score scale.
/// `score_at_100` is the axis's value in the request's [`QualityScale`].
pub fn demand_bar(score_at_100: f64, demand: f64, demand_exponent: f64) -> f64 {
    if demand <= 0.0 || score_at_100 <= 0.0 {
        return 0.0;
    }
    score_at_100 * (demand.clamp(0.0, 100.0) / 100.0).powf(demand_exponent)
}

/// The inverse of [`demand_bar`]: the demand (0..100) whose bar equals `score`
/// on the same scale. A route at or above `score_at_100` maps to 100.
pub fn demand_for_score(score_at_100: f64, score: f64, demand_exponent: f64) -> f64 {
    if score_at_100 <= 0.0 || score <= 0.0 || demand_exponent <= 0.0 {
        return 0.0;
    }
    100.0
        * (score / score_at_100)
            .clamp(0.0, 1.0)
            .powf(1.0 / demand_exponent)
}

/// A score-to-bar ratio capped at one. A zero bar means the axis is ignored.
pub fn fit_ratio(score: f64, bar: f64) -> f64 {
    if bar <= 0.0 {
        1.0
    } else {
        (score / bar).clamp(0.0, 1.0)
    }
}

/// Conservative defaults for models with no curated fact. Eligible but penalized.
pub const UNKNOWN_MODEL_SCORES: ModelScores = ModelScores {
    elo: 15.0,
    eq: 1_000.0,
    speed: 90.0,
};

pub const UNKNOWN_FACT_CONFIDENCE_PENALTY: f64 = 0.1;

/// A model is in the near-bar adequacy band at this fit ratio. Exact bar
/// clearance is tracked separately; this ratio remains the warning boundary.
/// Operator ruling 2026-09-23: 0.95, raised from 0.9. At 0.9 a model 153 elo
/// short of the iq-80 bar (deepseek-v4.1-flash, fit 0.92) counted as adequate
/// and took iq-80 masons whenever stronger subscription capacity was walled;
/// one such worker finished its edits and then looped for minutes on a long
/// verification step. At 0.95 a shortage falls through to best effort, which
/// ranks the most capable admissible model first.
pub const ADEQUACY_FLOOR: f64 = 0.95;
/// Best effort below this fit ratio is refused instead of silently dispatching a
/// dangerously weak route.
pub const MIN_BEST_EFFORT_ADEQUACY: f64 = 0.6;
pub const RELATIVE_SHORTLIST_DELTA: f64 = 0.12;

/// Normalized selection-cost at or below which routes compare as equally free.
pub const EFFECTIVELY_FREE_SELECTION_COST: f64 = 0.05;
/// Objective weight on soft quota pressure.
pub const OBJECTIVE_WEIGHT_QUOTA: f64 = 0.5;
/// $/Mtok output treated as fully expensive by normalized metered cost.
pub const COST_REFERENCE_PER_MTOK: f64 = 30.0;
/// Reference cost per message in USD used to normalize the token basket cost.
pub const BASKET_REFERENCE_COST_PER_MESSAGE: f64 = 0.05;

/// Fixed speed range used only for deterministic speed tie-breaking.
pub const SPEED_FLOOR_TPS: f64 = 50.0;
pub const SPEED_CEILING_TPS: f64 = 200.0;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn elo_demand_bar_calibration_exponent_0_35() {
        assert_eq!(DEFAULT_DEMAND_EXPONENT, 0.35);
        let top = 1_838.0;
        let entry_demand = |elo: f64| 100.0 * (elo / top).powf(1.0 / DEFAULT_DEMAND_EXPONENT);

        assert!((demand_bar(top, 100.0, DEFAULT_DEMAND_EXPONENT) - top).abs() < 1e-9);
        assert!(
            (entry_demand(1_621.0) - 69.84).abs() < 0.05,
            "luna calibration moved"
        );
        assert!(
            (entry_demand(1_721.0) - 82.87).abs() < 0.05,
            "qwen calibration moved"
        );
        assert!(
            (entry_demand(1_685.0) - 78.01).abs() < 0.05,
            "terra calibration moved"
        );
        assert!(
            (entry_demand(1_410.0) - 46.89).abs() < 0.05,
            "gemini-flash calibration moved"
        );
    }

    #[test]
    fn demand_for_score_inverts_demand_bar() {
        let top = 1_960.0;
        for demand in [10.0, 30.0, 50.0, 70.0, 100.0] {
            let bar = demand_bar(top, demand, DEFAULT_DEMAND_EXPONENT);
            assert!((demand_for_score(top, bar, DEFAULT_DEMAND_EXPONENT) - demand).abs() < 1e-9);
        }
        assert_eq!(demand_for_score(top, top, DEFAULT_DEMAND_EXPONENT), 100.0);
        assert!((demand_for_score(top, 1_884.0, DEFAULT_DEMAND_EXPONENT) - 89.3).abs() < 0.05);
        assert!((demand_for_score(top, 1_710.0, DEFAULT_DEMAND_EXPONENT) - 67.7).abs() < 0.05);
    }

    #[test]
    fn overqualification_term_is_zero_to_the_threshold_then_doubles_every_step() {
        let config = DEFAULT_OVERQUALIFICATION;
        assert_eq!(config.term(40.0), 0.0);
        assert!((config.term(50.0) - 0.05).abs() < 1e-12);
        assert!((config.term(60.0) - 0.15).abs() < 1e-12);
        assert!((config.term(70.0) - 0.35).abs() < 1e-12);
        let off = OverqualificationConfig {
            base: 0.0,
            ..config
        };
        assert_eq!(off.term(70.0), 0.0);
        let broken = OverqualificationConfig {
            doubling: 0.0,
            ..config
        };
        assert_eq!(broken.term(70.0), 0.0);
        let config = OverqualificationConfig {
            mode: OverqualificationMode::CostScaled,
            ..config
        };
        let mut previous = 0.0;
        for surplus in 0..=200 {
            let term = config.term(surplus as f64);
            assert!(term >= previous && term <= 19.0);
            previous = term;
        }
        assert_eq!(config.term(f64::MAX), 19.0);
        assert_eq!(off.term(f64::MAX), 0.0);
    }

    #[test]
    fn cost_scaled_overqualification_curve_values() {
        let config = OverqualificationConfig {
            mode: OverqualificationMode::CostScaled,
            ..DEFAULT_OVERQUALIFICATION
        };
        for (surplus, factor) in [
            (0.0, 1.0),
            (25.0, 1.0),
            (30.0, 1.5),
            (35.0, 2.25),
            (50.0, 7.59375),
            (62.0, 20.0),
            (100.0, 20.0),
        ] {
            assert!(
                (1.0 + config.term(surplus) - factor).abs() < 1e-12,
                "surplus {surplus}: expected factor {factor}"
            );
        }
        for surplus in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            assert_eq!(config.term(surplus), 0.0);
        }
    }

    #[test]
    fn cost_scaled_overqualification_cap_starts_between_61_and_62_surplus() {
        let config = OverqualificationConfig {
            mode: OverqualificationMode::CostScaled,
            ..DEFAULT_OVERQUALIFICATION
        };
        // 1.5^((surplus - 25) / 5) reaches 20 at about 61.942 surplus.
        assert!(1.0 + config.term(61.94) < 20.0);
        assert_eq!(1.0 + config.term(61.95), 20.0);
    }

    #[test]
    fn zero_demand_has_zero_bar() {
        assert_eq!(demand_bar(1_838.0, 0.0, DEFAULT_DEMAND_EXPONENT), 0.0);
        assert_eq!(fit_ratio(15.0, 0.0), 1.0);
    }

    #[test]
    fn fit_ratio_is_capped_at_one() {
        assert_eq!(fit_ratio(50.0, 100.0), 0.5);
        assert_eq!(fit_ratio(200.0, 100.0), 1.0);
    }
}
