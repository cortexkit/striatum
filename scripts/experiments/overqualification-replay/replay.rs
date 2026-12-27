//! Over-qualification penalty replay.
//!
//! Re-runs every recorded single-route decision of the study window through the
//! routing core's own selection (`select_model_route_with_config`) with the
//! inputs `extract.py` recovered from the decision row, first with no penalty
//! (the baseline that must reproduce the recorded winner) and then once per grid
//! point of the proposed term.
//!
//! Two placements of the term are replayed:
//! - `pre`: the term is added to the route's own selection cost, which is what
//!   "add it to selection cost" means in today's code. It is run through the
//!   real library by raising the route's quota pressure by `penalty / 0.5`
//!   (selection cost = cost + 0.5 x pressure, nothing else reads pressure).
//! - `post`: the term is added AFTER the subscription-pool collapse, so a route
//!   keeps its own term even when a cheaper pool-mate sets the pool's price.
//!   The library has no hook for this, so the ordering is re-implemented here;
//!   the same re-implementation is checked against the library on `pre` for
//!   every decision and grid point (`reimpl_mismatch` in the output).
//! - `guard`: `pre`, except the term may only move a decision to a route whose
//!   adequacy is at least the baseline winner's; otherwise the baseline winner
//!   stands (re-implemented ordering only).
//!
//! Build in Striatum: copy to crates/striatum-store/examples/overq_replay.rs and
//! `cargo run --release -p striatum-store --example overq_replay --
//! <clean snapshot> <decisions.jsonl> <world.json> <out.jsonl>`. The replay
//! migrates only its own disposable clone of the snapshot.

use std::collections::{HashMap, HashSet};
use std::io::{BufRead, Write};
use std::path::Path;

use striatum_core::model_facts::{ModelFact, ModelRequirements, ModelRoute, RoutePricing};
use striatum_core::model_identity::compare_legacy_route_keys;
use striatum_core::model_router::{price_selection_shortlist, PricedShortlist};
use striatum_core::provider_model_spec::ExclusionPolicy;
use striatum_core::route_state_store::RouteStateStore;
use striatum_core::{
    admit_routes, select_model_route_with_config, CapacityId, ModelRouteStateSnapshot, RouteId,
    RouteRuntimeState, RouteSet, SelectModelRouteInput, COST_REFERENCE_PER_MTOK,
    DEFAULT_ROUTING_CONFIG, OBJECTIVE_WEIGHT_QUOTA, RELATIVE_SHORTLIST_DELTA,
};
use striatum_store::SqliteRouteStateStore;

use serde_json::{json, Value};

// Keep the replay self-contained when copied into the store's examples.
mod support {
    use cortexkit_store_types::StorageDescriptor;
    use rusqlite::{Connection, OpenFlags, OptionalExtension};
    use std::path::{Path, PathBuf};

    /// Reuse the recorded owner of a disposable snapshot, if it has one. A legacy
    /// snapshot can be claimed under a tool identity because it is never published.
    pub(super) fn descriptor(path: &Path, fallback: &str) -> rusqlite::Result<StorageDescriptor> {
        let mut descriptor = striatum_store::dev_descriptor(fallback, path.to_string_lossy());
        let conn = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        let owned: bool = conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'cortexkit_owner')",
            [],
            |row| row.get(0),
        )?;
        if owned {
            let owner = conn
                .query_row(
                    "SELECT module_id, storage_namespace FROM cortexkit_owner WHERE id = 1",
                    [],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .optional()?;
            if let Some(owner) = owner {
                (descriptor.module_id, descriptor.storage_namespace) = owner;
            }
        }
        Ok(descriptor)
    }

    pub(super) fn history_path(state: &Path) -> PathBuf {
        let name = state.file_name().unwrap_or_default();
        if name == "state.db" || name == "store.db" {
            state.with_file_name("history.db")
        } else {
            let mut name = name.to_os_string();
            name.push(".history.db");
            state.with_file_name(name)
        }
    }

    pub(super) fn clone_clean_pair(source: &Path, dir: &Path) -> std::io::Result<PathBuf> {
        let local = dir.join(
            source
                .file_name()
                .expect("snapshot path must have a basename"),
        );
        for (input, output) in [
            (source.to_path_buf(), local.clone()),
            (history_path(source), history_path(&local)),
        ] {
            for suffix in ["-wal", "-shm", "-journal"] {
                let mut sidecar = input.as_os_str().to_os_string();
                sidecar.push(suffix);
                if Path::new(&sidecar).try_exists()? {
                    return Err(std::io::Error::other(format!(
                        "snapshot must be cleanly closed: {}",
                        input.display()
                    )));
                }
            }
            if input == source || input.try_exists()? {
                std::fs::copy(input, output)?;
            }
        }
        Ok(local)
    }
}

const EFFECTIVELY_FREE: f64 = 0.05;

#[derive(Clone, Copy)]
struct Grid {
    x: f64,
    h: f64,
    base: f64,
}

fn penalty(model_iq: f64, demand: f64, g: Grid) -> f64 {
    let surplus = model_iq - demand;
    if surplus <= g.x {
        0.0
    } else {
        g.base * (2f64.powf((surplus - g.x) / g.h) - 1.0)
    }
}

/// The inverse of `demand_bar`: the demand (0..100) whose bar equals this score.
fn model_iq(elo: f64, top: f64, exponent: f64) -> f64 {
    if top <= 0.0 {
        return 0.0;
    }
    100.0 * (elo / top).clamp(0.0, 1.0).powf(1.0 / exponent)
}

#[derive(Default)]
struct Config {
    exclude: Vec<String>,
    subscription_providers: HashSet<String>,
    subscription_routes: HashSet<String>,
    metered_on_pi: HashSet<String>,
    epoch_winners: HashMap<String, Vec<String>>,
    epoch_excludes: HashMap<String, Vec<String>>,
}

fn strs(v: &Value) -> Vec<String> {
    v.as_array()
        .map(|a| {
            a.iter()
                .filter_map(|s| s.as_str().map(String::from))
                .collect()
        })
        .unwrap_or_default()
}

fn is_covered(cfg: &Config, harness: Option<&str>, route: &ModelRoute) -> bool {
    let provider = route.id().capacity().provider();
    if harness == Some("pi") && cfg.metered_on_pi.contains(provider) {
        return false;
    }
    cfg.subscription_routes
        .contains(&route.id().legacy_route_key())
        || cfg.subscription_providers.contains(provider)
}

fn normalized_metered_cost(fact: &ModelFact) -> f64 {
    let mult = match fact.subscription_multiplier {
        Some(m) if m.is_finite() && m > 0.0 => m,
        _ => 1.0,
    };
    if let Some(p) = fact.cost_per_m_tok_out {
        return (p / mult / COST_REFERENCE_PER_MTOK).clamp(0.0, 1.0);
    }
    if let Some(t) = fact.cost_tier {
        return (t / 6.0).min(1.0);
    }
    1.0
}

fn canon(x: f64) -> f64 {
    x + 0.0
}

struct Cand {
    id: RouteId,
    iq: f64,
    provider: String,
    covered: bool,
    cost: f64,
    pen: f64,
    adequacy: f64,
    raw_adequacy: f64,
    abundance: Option<f64>,
    speed: f64,
    metered: f64,
}

/// Re-implementation of `route_order_keys` + `compare_route_order_keys`
/// (model_router.rs) with the penalty placed before or after the pool collapse.
fn reimpl_winner(cands: &[Cand], best_effort: bool, post: bool) -> Option<&RouteId> {
    let own = |c: &Cand| if post { c.cost } else { c.cost + c.pen };
    let mut pools: HashMap<&str, (f64, usize)> = HashMap::new();
    for c in cands.iter().filter(|c| c.covered) {
        let e = pools
            .entry(c.provider.as_str())
            .or_insert((f64::INFINITY, 0));
        e.0 = e.0.min(own(c));
        e.1 += 1;
    }
    struct K<'a> {
        id: &'a RouteId,
        cost_key: f64,
        in_bucket: bool,
        adequacy: f64,
        raw: f64,
        abundance: i64,
        speed: f64,
        metered: f64,
    }
    let keys: Vec<K> = cands
        .iter()
        .map(|c| {
            let (pool_cost, shared) = if c.covered {
                let (m, n) = pools[c.provider.as_str()];
                (m, n >= 2)
            } else {
                (own(c), false)
            };
            let priced = if post { pool_cost + c.pen } else { pool_cost };
            let free = priced <= EFFECTIVELY_FREE;
            let ab = c.abundance.filter(|v| v.is_finite()).unwrap_or(1.0);
            K {
                id: &c.id,
                cost_key: if free { 0.0 } else { priced },
                in_bucket: free || shared,
                adequacy: c.adequacy,
                raw: c.raw_adequacy,
                abundance: (ab * 1000.0).round() as i64,
                speed: c.speed,
                metered: c.metered,
            }
        })
        .collect();
    let cmp = |a: &K, b: &K| {
        use std::cmp::Ordering;
        let ba = |k: &K| if k.in_bucket { k.adequacy } else { 0.0 };
        let bb = |k: &K| if k.in_bucket { k.abundance } else { 0 };
        let first = if best_effort {
            canon(b.adequacy).total_cmp(&canon(a.adequacy))
        } else {
            Ordering::Equal
        };
        first
            .then(canon(a.cost_key).total_cmp(&canon(b.cost_key)))
            .then(b.in_bucket.cmp(&a.in_bucket))
            .then(canon(ba(b)).total_cmp(&canon(ba(a))))
            .then(bb(b).cmp(&bb(a)))
            .then(canon(b.speed).total_cmp(&canon(a.speed)))
            .then(canon(a.metered).total_cmp(&canon(b.metered)))
            .then(canon(b.adequacy).total_cmp(&canon(a.adequacy)))
            .then(canon(b.raw).total_cmp(&canon(a.raw)))
            .then_with(|| compare_legacy_route_keys(a.id, b.id))
    };
    keys.iter().min_by(|a, b| cmp(a, b)).map(|k| k.id)
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    replay_file(
        Path::new(&args[1]),
        Path::new(&args[2]),
        Path::new(&args[3]),
        Path::new(&args[4]),
        std::env::var_os("OVERQ_BASELINE_ONLY").is_some(),
        std::env::var_os("OVERQ_TODAY_FENCE").is_some(),
    );
}

fn open_replay_store(source: &Path, scratch: &Path) -> SqliteRouteStateStore {
    let copy = support::clone_clean_pair(source, scratch).expect("clone clean store snapshot");
    let descriptor =
        support::descriptor(&copy, "overqualification-replay").expect("read copy owner");
    SqliteRouteStateStore::open(&descriptor).expect("open disposable store copy")
}

fn replay_file(
    store_path: &Path,
    decisions_path: &Path,
    config_path: &Path,
    out_path: &Path,
    baseline_only: bool,
    today_fence: bool,
) {
    let scratch = cortexkit_test_support::ScratchDir::new("overqualification-replay");
    let store = open_replay_store(store_path, scratch.path());
    let config: Value =
        serde_json::from_str(&std::fs::read_to_string(config_path).unwrap()).unwrap();
    let to_map = |v: &Value| -> HashMap<String, f64> {
        v.as_object()
            .map(|o| {
                o.iter()
                    .filter_map(|(k, v)| v.as_f64().map(|f| (k.clone(), f)))
                    .collect()
            })
            .unwrap_or_default()
    };
    let pricing = RoutePricing {
        subscription_multipliers: to_map(&config["subscription_multipliers"]),
        speed_multipliers: to_map(&config["speed_multipliers"]),
        ..Default::default()
    };
    let cfg = Config {
        exclude: strs(&config["exclude"]),
        subscription_providers: strs(&config["subscription_providers"])
            .into_iter()
            .collect(),
        subscription_routes: strs(&config["subscription_routes"]).into_iter().collect(),
        metered_on_pi: strs(&config["metered_on_pi"]).into_iter().collect(),
        epoch_winners: config["epoch_winners"]
            .as_object()
            .map(|o| o.iter().map(|(k, v)| (k.clone(), strs(v))).collect())
            .unwrap_or_default(),
        epoch_excludes: config["epoch_excludes"]
            .as_object()
            .map(|o| o.iter().map(|(k, v)| (k.clone(), strs(v))).collect())
            .unwrap_or_default(),
    };
    // OVERQ_BASELINE_ONLY skips the grid; calibrate.py uses it to fit the
    // per-revision fence quickly.
    let mut grid = Vec::new();
    for x in [20.0, 30.0, 40.0] {
        for h in [5.0, 10.0, 20.0] {
            for base in [0.02, 0.05, 0.1] {
                grid.push(Grid { x, h, base });
            }
        }
    }
    let mut facts_cache: Option<(i64, Vec<ModelFact>)> = None;
    let mut out = std::io::BufWriter::new(std::fs::File::create(out_path).unwrap());
    let reader = std::io::BufReader::new(std::fs::File::open(decisions_path).unwrap());
    for line in reader.lines() {
        let d: Value = serde_json::from_str(&line.unwrap()).unwrap();
        if d["kind"] != "single" {
            continue;
        }
        let ts = d["ts"].as_f64().unwrap();
        let bucket = (ts / 60_000.0).floor() as i64;
        if facts_cache.as_ref().map(|(b, _)| *b) != Some(bucket) {
            facts_cache = Some((
                bucket,
                store.get_facts_with_observed_speed(ts, &pricing).unwrap(),
            ));
        }
        // Stored cooldowns and quota blocks may postdate the replayed decision.
        // Historical replay takes availability from the recording alone.
        let runtime = ModelRouteStateSnapshot {
            now: ts,
            ..Default::default()
        };
        let decision = ReplayDecision::new(
            &d,
            &facts_cache.as_ref().unwrap().1,
            &cfg,
            today_fence,
            runtime,
        );
        writeln!(out, "{}", decision.score(baseline_only, &grid)).unwrap();
    }
}

struct ReplayDecision<'a> {
    d: &'a Value,
    facts: &'a [ModelFact],
    cfg: &'a Config,
    requirements: ModelRequirements,
    available: RouteSet,
    operator: Vec<String>,
    snapshot: ModelRouteStateSnapshot,
}

impl<'a> ReplayDecision<'a> {
    fn new(
        d: &'a Value,
        facts: &'a [ModelFact],
        cfg: &'a Config,
        today_fence: bool,
        mut snapshot: ModelRouteStateSnapshot,
    ) -> Self {
        let requirements = ModelRequirements {
            iq: d["iq"].as_f64().unwrap_or(0.0),
            eq: d["eq"].as_f64().unwrap_or(0.0),
        };

        // Availability: the mason's recorded host list when joinable, else every
        // catalog route minus what the decision recorded as not available.
        // Old host lists matched both spellings: p/team/small could mean the
        // model team/small or the model team at reasoning effort small.
        let recorded = d["available"]
            .as_array()
            .is_some_and(|list| !list.is_empty());
        let host: HashSet<_> = strs(&d["available"]).into_iter().collect();
        let unavailable: HashSet<_> = strs(&d["not_available"]).into_iter().collect();
        let available: RouteSet = facts
            .iter()
            .map(ModelFact::route_id)
            .filter(|id| {
                if !recorded {
                    !unavailable.contains(&id.legacy_route_key())
                } else {
                    host.contains(&id.legacy_route_key())
                        || host.contains(&id.capacity().legacy_capacity_key())
                }
            })
            .collect();
        // Operator fence: today's list, re-admitting routes that won a decision
        // under the same recorded policy revision, adding the routes
        // calibrate.py inferred were fenced in that revision, then re-excluding
        // what this decision itself recorded as operator-excluded.
        let mut operator = cfg.exclude.clone();
        if let Some(policy) = d["policy"].as_str() {
            for w in cfg.epoch_winners.get(policy).into_iter().flatten() {
                operator.push(format!("-{w}"));
            }
            operator.extend(
                cfg.epoch_excludes
                    .get(policy)
                    .into_iter()
                    .flatten()
                    .cloned(),
            );
        }
        // OVERQ_TODAY_FENCE replays every decision under today's fence alone
        // (world.json carries no per-revision entries in that mode): the
        // forward-looking view of what the term would do from now on.
        if !today_fence {
            operator.extend(strs(&d["listed_operator_excluded"]));
        }
        // The decision's rejections for a used-up quota, a pause or the caller's
        // own exclusion are route keys, which can name one variant. A request's
        // list takes only whole models, so they join the fence.
        operator.extend(strs(&d["walls"]));
        operator.extend(strs(&d["caller_excluded"]));

        // Runtime: recorded pressure per capacity, abundance from the nearest
        // recorded winner of the same provider window.
        if let Some(p) = d["pressure"].as_object() {
            for (cap, v) in p {
                if let Some(v) = v.as_f64() {
                    let state = match CapacityId::from_legacy_key(cap) {
                        Some(id) => snapshot.by_capacity.entry(id.to_owned_id()).or_default(),
                        None => snapshot.legacy_capacities.entry(cap.clone()).or_default(),
                    };
                    state.quota_pressure = Some(v);
                }
            }
        }
        let abundance: HashMap<String, f64> = d["abundance"]
            .as_object()
            .map(|o| {
                o.iter()
                    .filter_map(|(k, v)| v["value"].as_f64().map(|f| (k.clone(), f)))
                    .collect()
            })
            .unwrap_or_default();
        for f in facts {
            if let Some(a) = abundance.get(&f.provider_id) {
                let cap = f.route_id().capacity().to_owned_id();
                let s = snapshot.by_capacity.entry(cap).or_default();
                s.quota_abundance = Some(*a);
                s.quota_abundance_window = Some("replay".into());
            }
        }

        Self {
            d,
            facts,
            cfg,
            requirements,
            available,
            operator,
            snapshot,
        }
    }

    fn input(&self, snap: ModelRouteStateSnapshot) -> SelectModelRouteInput<'_> {
        let h = self.d["harness"].as_str();
        let cfg = self.cfg;
        SelectModelRouteInput {
            target_agent: self.d["agent"].as_str().unwrap_or("").to_string(),
            // The study replays worker decisions; a head (the operator's
            // `head_agents`) may spend a subscription's kept-free reserve,
            // which the decision row does not record.
            target_is_head: false,
            requirements: self.requirements,
            available_models: self.available.clone(),
            facts: self.facts.to_vec(),
            runtime_snapshot: Some(snap),
            exclude_route_keys: Vec::new(),
            operator_exclude_keys: self.operator.clone(),
            computed_operator_exclusions: Vec::new(),
            required_capabilities: None,
            is_subscription_route: Some(Box::new(move |r: &ModelRoute| is_covered(cfg, h, r))),
            min_best_effort_adequacy: None,
            prefer_prompt_cache: false,
            providers_without_prompt_cache: HashSet::new(),
            providers_without_cache_write_reports: HashSet::new(),
        }
    }

    fn baseline(&self) -> Result<striatum_core::SelectedModelRoute, striatum_core::NoRouteError> {
        select_model_route_with_config(self.input(self.snapshot.clone()), &DEFAULT_ROUTING_CONFIG)
    }

    fn priced(&self) -> Result<PricedShortlist, striatum_core::NoRouteError> {
        price_selection_shortlist(self.input(self.snapshot.clone()), &DEFAULT_ROUTING_CONFIG)
    }

    fn score(&self, baseline_only: bool, grid: &[Grid]) -> Value {
        let Self {
            d,
            facts,
            cfg,
            requirements,
            available,
            operator,
            snapshot,
        } = self;
        let routing_config = DEFAULT_ROUTING_CONFIG;
        let exponent = routing_config.demand_exponent;
        let harness = d["harness"].as_str();
        let baseline = self.baseline();
        let mut rec = json!({
            "id": d["id"],
            "recorded": d["winner"],
        });
        let Ok(baseline) = baseline else {
            rec["baseline"] = Value::Null;
            rec["baseline_error"] = json!(baseline.err().unwrap().reason.as_str());
            return rec;
        };
        rec["baseline"] = json!(baseline.route_id.legacy_route_key());
        rec["baseline_cost"] = json!(baseline.score.selection_cost);
        if baseline_only {
            return rec;
        }

        // Candidate facts for the term and the re-implemented ordering.
        let admission = admit_routes(
            facts,
            Some(snapshot),
            ExclusionPolicy {
                operator,
                computed_operator: &[],
                caller: &[],
            },
            None,
            available,
            requirements,
            &routing_config,
        );
        let top = admission.top_routable.elo;
        rec["top_elo"] = json!(top);
        rec["top_eq"] = json!(admission.top_routable.eq);
        let priced = self.priced().ok();
        let max_adequacy = admission
            .admitted
            .iter()
            .map(|a| a.adequacy.adequacy)
            .fold(f64::NEG_INFINITY, f64::max);
        let cleared = admission
            .admitted
            .iter()
            .filter(|a| a.adequacy.clears_adequacy_floor())
            .count();
        let best_effort = cleared == 0;
        let shortlist: Vec<&striatum_core::AdmittedRoute> = admission
            .admitted
            .iter()
            .filter(|a| {
                if best_effort {
                    a.adequacy.adequacy >= max_adequacy - RELATIVE_SHORTLIST_DELTA
                } else {
                    a.adequacy.clears_adequacy_floor()
                }
            })
            .collect();
        let cost_by_id: HashMap<_, _> = priced
            .as_ref()
            .map(|p| {
                p.routes
                    .iter()
                    .map(|r| (r.route_id.clone(), r.selection_cost))
                    .collect()
            })
            .unwrap_or_default();
        let iq_of =
            |a: &striatum_core::AdmittedRoute| model_iq(a.route.fact.scores.elo, top, exponent);
        rec["shortlist"] = json!(shortlist
            .iter()
            .map(|a| json!({
                "k": a.route.id().legacy_route_key(),
                "iq": iq_of(a),
                "eqd": model_iq(a.route.fact.scores.eq, admission.top_routable.eq, exponent),
                "a": a.adequacy.adequacy,
                "c": cost_by_id.get(a.route.id()),
                "cov": is_covered(cfg, harness, &a.route),
                "sp": ((a.route.fact.scores.speed - 50.0) / 150.0).clamp(0.0, 1.0),
            }))
            .collect::<Vec<_>>());
        let mut cands: Vec<Cand> = shortlist
            .iter()
            .map(|a| Cand {
                id: a.route.id().clone(),
                iq: iq_of(a),
                provider: a.route.id().capacity().provider().to_owned(),
                covered: is_covered(cfg, harness, &a.route),
                cost: cost_by_id.get(a.route.id()).copied().unwrap_or(f64::NAN),
                pen: 0.0,
                adequacy: a.adequacy.adequacy,
                raw_adequacy: a.adequacy.raw_adequacy,
                abundance: a.runtime.quota_abundance,
                speed: ((a.route.fact.scores.speed - 50.0) / 150.0).clamp(0.0, 1.0),
                metered: normalized_metered_cost(&a.route.fact),
            })
            .collect();
        let reimpl_base = reimpl_winner(&cands, best_effort, false);
        rec["reimpl_baseline_ok"] = json!(reimpl_base == Some(&baseline.route_id));

        let mut variants = serde_json::Map::new();
        let mut mismatches = 0;
        for g in grid {
            for c in cands.iter_mut() {
                c.pen = penalty(c.iq, requirements.iq, *g);
            }
            // pre: through the real library via pressure injection.
            let mut snap = snapshot.clone();
            for (c, route) in cands.iter().zip(&shortlist) {
                if c.pen > 0.0 {
                    let base_state: RouteRuntimeState = {
                        let mut s = snap
                            .capacity_state(route.route.id().capacity().as_view())
                            .cloned()
                            .unwrap_or_default();
                        if let Some(r) = snap.route_state(route.route.id().as_view()) {
                            if r.quota_pressure.is_some() {
                                s.quota_pressure = r.quota_pressure;
                            }
                        }
                        s
                    };
                    let entry = snap.route_state_or_default(route.route.id().as_view());
                    entry.quota_pressure = Some(
                        base_state.quota_pressure.unwrap_or(0.0) + c.pen / OBJECTIVE_WEIGHT_QUOTA,
                    );
                }
            }
            let pre = select_model_route_with_config(self.input(snap), &routing_config)
                .map(|s| s.route_id)
                .ok();
            let pre_reimpl = reimpl_winner(&cands, best_effort, false);
            if pre.as_ref() != pre_reimpl {
                mismatches += 1;
            }
            let post = reimpl_winner(&cands, best_effort, true);
            // guard: `pre`, but the term may only move the decision to a route
            // that fits the demand at least as well (adequacy >= the baseline
            // winner's); otherwise the baseline winner stands. A route's term
            // can then never trade a demanded axis (in practice eq) for cost.
            let adequacy_of = |id: &RouteId| {
                cands
                    .iter()
                    .find(|c| &c.id == id)
                    .map(|c| c.adequacy)
                    .unwrap_or(0.0)
            };
            let guard = match pre_reimpl {
                Some(w) if adequacy_of(w) >= adequacy_of(&baseline.route_id) - 1e-12 => pre_reimpl,
                _ => Some(&baseline.route_id),
            };
            let render = |id: Option<&RouteId>| id.map(RouteId::legacy_route_key);
            variants.insert(
                format!("{}|{}|{}", g.x, g.h, g.base),
                json!({"pre": render(pre.as_ref()), "post": render(post), "guard": render(guard)}),
            );
        }
        rec["variants"] = Value::Object(variants);
        rec["reimpl_mismatch"] = json!(mismatches);
        rec
    }
}

#[cfg(test)]
mod replay_tests {
    use super::*;
    use cortexkit_test_support::ScratchDir;
    use rusqlite::{Connection, OpenFlags};
    use striatum_core::{FactSource, RouteStateUpdate};

    const NOW: i64 = 1_800_000_000_000;
    const KEY: &str = "fixture-provider/team/small";
    const CONTROL: &str = "fixture-provider/control";

    fn fact(model: &str, variant: Option<&str>, elo: f64, output: f64) -> ModelFact {
        serde_json::from_value(json!({
            "providerID":"fixture-provider", "modelID":model, "variant":variant,
            "scores":{"elo":elo,"eq":elo,"speed":100.0},
            "costPerMTokOut":output,"confidence":"curated"
        }))
        .unwrap()
    }

    fn schema_version(path: &Path) -> i64 {
        Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)
            .unwrap()
            .query_row(
                "SELECT max(version) FROM cortexkit_schema_version",
                [],
                |row| row.get(0),
            )
            .unwrap()
    }

    fn fixture(path: &Path, version: u32) -> ModelFact {
        let desc = striatum_store::dev_descriptor("replay-fixture", path.to_string_lossy());
        let store = SqliteRouteStateStore::open_at_version_for_test(&desc, version).unwrap();
        let effort = fact("team", Some("small"), 1650.0, 6.0);
        let literal = fact("team/small", None, 1700.0, 12.0);
        store.upsert_fact(&effort, FactSource::Override).unwrap();
        if version == 117 {
            store
                .update_route_state(
                    KEY,
                    "fixture-provider/team",
                    &RouteStateUpdate {
                        quota_exhausted_until: Some((NOW + 200) as f64),
                        observed_at_ms: Some(NOW),
                        ..Default::default()
                    },
                )
                .unwrap();
        }
        store.upsert_fact(&literal, FactSource::Override).unwrap();
        store
            .upsert_fact(&fact("control", None, 1680.0, 24.0), FactSource::Override)
            .unwrap();
        if version == 117 {
            for (capacity, deadline) in [(KEY, NOW + 400), ("fixture-provider/other", NOW + 300)] {
                store
                    .update_route_state(
                        KEY,
                        capacity,
                        &RouteStateUpdate {
                            cooldown_until: Some(deadline as f64),
                            observed_at_ms: Some(NOW),
                            ..Default::default()
                        },
                    )
                    .unwrap();
            }
        }
        effort
    }

    fn decision(id: &str, ts: i64) -> Value {
        // All three candidates clear this demand without a surplus surcharge.
        json!({"id":id,"kind":"single","ts":ts,"iq":90,"available":[KEY,CONTROL],"winner":KEY})
    }

    #[test]
    fn recorded_only_replay_preserves_old_and_new_sources_and_does_not_apply_later_walls() {
        let args = ScratchDir::new("replay-recording");
        let decisions = args.join("decisions.jsonl");
        let config = args.join("world.json");
        let mut walled = decision("recorded-wall", NOW - 1);
        walled["walls"] = json!([KEY]);
        let recorded = format!("{}\n{walled}\n", decision("historical", NOW - 1));
        std::fs::write(&decisions, &recorded).unwrap();
        std::fs::write(&config, "{}\n").unwrap();

        let run = |version| {
            let original = ScratchDir::new("replay-original");
            let state = original.join("store.db");
            let history = original.join("history.db");
            fixture(&state, version);
            let state_bytes = std::fs::read(&state).unwrap();
            let history_bytes = std::fs::read(&history).unwrap();
            let output = args.join(format!("replay-{version}.jsonl"));
            replay_file(&state, &decisions, &config, &output, true, false);
            assert_eq!(std::fs::read(&state).unwrap(), state_bytes);
            assert_eq!(std::fs::read(&history).unwrap(), history_bytes);
            assert_eq!(schema_version(&state), i64::from(version));
            assert_eq!(schema_version(&history), 1);
            std::fs::read_to_string(output).unwrap()
        };
        let old = run(116);
        let new = run(117);
        assert_eq!(old, new);
        let rows: Vec<Value> = old
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(
            rows,
            [
                json!({"id":"historical","recorded":KEY,"baseline":KEY,"baseline_cost":0.4}),
                json!({"id":"recorded-wall","recorded":KEY,"baseline":CONTROL,"baseline_cost":0.8}),
            ]
        );
        assert_eq!(std::fs::read_to_string(decisions).unwrap(), recorded);
        assert_eq!(std::fs::read_to_string(config).unwrap(), "{}\n");
    }

    #[test]
    fn snapshot_replay_keeps_colliding_walls_and_shortlist_prices_separate() {
        let original = ScratchDir::new("replay-117-original");
        let copy = ScratchDir::new("replay-117-copy");
        let state = original.join("store.db");
        let effort = fixture(&state, 117);
        let store = open_replay_store(&state, copy.path());
        let mut facts = store
            .get_facts_with_observed_speed(NOW as f64, &Default::default())
            .unwrap();
        let literal = RouteId::from_parts("fixture-provider", "team/small", None).to_owned_id();
        let effort_id = effort.route_id().to_owned_id();
        assert!(facts.iter().any(|f| f.route_id() == literal.as_view()));
        assert!(!facts.iter().any(|f| f.route_id() == effort_id.as_view()));
        // The catalog has one fact per spelling; the decision can still score
        // the displaced fact against its own persisted runtime state.
        facts.push(effort);
        let cfg = Config::default();
        let check_at = |now, facts, expected: &[(&RouteId, i64)], winner, cost| {
            let row = decision("snapshot", now);
            let snapshot = store.build_snapshot_at_for_test(now as f64, now).unwrap();
            let replay = ReplayDecision::new(&row, facts, &cfg, false, snapshot);
            let baseline = replay.baseline().unwrap();
            assert_eq!(baseline.route_id, winner);
            assert_eq!(baseline.score.selection_cost, cost);
            for id in [&effort_id, &literal] {
                let rejection = baseline.rejected.iter().find(|r| &r.route_id == id);
                match expected.iter().find(|(r, _)| *r == id) {
                    Some((_, until)) => {
                        let rejection = rejection.unwrap_or_else(|| panic!("{id:?} open at {now}"));
                        assert_eq!(rejection.reason, "cooldown_active");
                        assert!(rejection
                            .detail
                            .as_deref()
                            .unwrap()
                            .contains(&format!("until_ms={until},")));
                    }
                    None => assert!(rejection.is_none(), "{id:?} at {now}: {rejection:?}"),
                }
            }
        };
        let control = RouteId::from_parts("fixture-provider", "control", None).to_owned_id();
        let typed = store
            .build_snapshot_at_for_test((NOW + 150) as f64, NOW + 150)
            .unwrap();
        assert_eq!(
            typed.by_capacity[effort_id.capacity()].quota_exhausted_until,
            Some((NOW + 200) as f64)
        );
        assert_eq!(
            typed.by_route[&literal].cooldown_until,
            Some((NOW + 400) as f64)
        );
        assert_eq!(
            typed.unresolved_routes[KEY].state.cooldown_until,
            Some((NOW + 300) as f64)
        );
        check_at(
            NOW + 250,
            &facts,
            &[(&effort_id, NOW + 300), (&literal, NOW + 400)],
            control,
            0.8,
        );
        check_at(
            NOW + 350,
            &facts,
            &[(&literal, NOW + 400)],
            effort_id.clone(),
            0.2,
        );

        let at = NOW + 450;
        let row = decision("both-open", at);
        let snapshot = store.build_snapshot_at_for_test(at as f64, at).unwrap();
        for _ in 0..2 {
            let replay = ReplayDecision::new(&row, &facts, &cfg, false, snapshot.clone());
            let priced = replay.priced().unwrap();
            assert!(
                !priced.use_basket,
                "historical replay uses a single output-price shortlist"
            );
            assert_eq!(priced.routes.len(), 3);
            for (route, cost) in [(&effort_id, 0.2), (&literal, 0.4)] {
                let entry = priced.routes.iter().find(|p| &p.route_id == route).unwrap();
                assert_eq!(entry.route_key, KEY);
                assert_eq!(entry.selection_cost, cost);
            }
            let record = replay.score(false, &[]);
            assert_eq!(record["baseline_cost"], 0.2);
            let mut colliding: Vec<_> = record["shortlist"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|r| r["k"] == KEY)
                .collect();
            colliding.sort_by(|a, b| {
                a["iq"]
                    .as_f64()
                    .unwrap()
                    .total_cmp(&b["iq"].as_f64().unwrap())
            });
            assert_eq!(
                colliding
                    .iter()
                    .map(|r| r["c"].as_f64().unwrap())
                    .collect::<Vec<_>>(),
                [0.2, 0.4]
            );
            assert_eq!(record["reimpl_baseline_ok"], true);
            facts.reverse();
        }
    }
}
