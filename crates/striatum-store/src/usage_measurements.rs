//! Independent generation timing and its overlay on catalog speed.

use super::*;

macro_rules! speed_sample_query {
    ($route:literal) => {
        concat!(
            "SELECT output_tokens, duration_ms
     FROM model_route_speed_samples INDEXED BY model_route_speed_samples_route_tier_observed_idx
     WHERE route_key = ",
            $route,
            " AND population_service_tier IS ?7 AND population_speed IS ?8
       AND observed_at > ?2 AND observed_at <= ?3
       AND output_tokens >= ?4 AND duration_ms >= ?5
     ORDER BY observed_at DESC
     LIMIT ?6"
        )
    };
}

/// Fetch one route's bounded sample set through the route/time index, excluding
/// rows exactly seven days old.
pub const OBSERVED_SPEED_SAMPLES_SQL: &str = speed_sample_query!("?1");

// SQLite runs the same bounded seek for each key, without returning one SQL
// statement per key across the store boundary.
const BATCHED_SPEED_SAMPLES_SQL: &str = concat!(
    "SELECT routes.value, (SELECT json_group_array(json_array(output_tokens, duration_ms)) FROM (",
    speed_sample_query!("routes.value"),
    ")) FROM json_each(?1) AS routes",
);

#[derive(Debug, Clone, PartialEq)]
pub(super) struct ObservedSpeedAggregate {
    route_key: String,
    pub(super) sample_count: i64,
    pub(super) output_tokens: i64,
    duration_ms: i64,
    /// Trusted speed for the window, or `None` when the trust gates reject it.
    /// See `observed_speed_from_samples`.
    pub(super) speed: Option<f64>,
}

/// Trusted observed speed, in output tokens per second, for one route's bounded
/// sample window of `(output_tokens, duration_ms)` rows.
///
/// The window must hold at least `OBSERVED_SPEED_MIN_SAMPLES` rows and
/// `OBSERVED_SPEED_MIN_OUTPUT_TOKENS` output tokens in total; otherwise the
/// signal is untrusted and the result is `None`. The speed is the median of the
/// per-sample speeds rather than total tokens over total duration: a single very
/// long generation (for example one that ran to the output-token limit) would
/// otherwise dominate both sums and set the route's speed on its own.
fn observed_speed_from_samples(samples: &[(i64, i64)]) -> Option<f64> {
    if samples.len() < OBSERVED_SPEED_MIN_SAMPLES {
        return None;
    }
    let output_tokens: i64 = samples.iter().map(|(output, _)| output).sum();
    if (output_tokens as f64) < OBSERVED_SPEED_MIN_OUTPUT_TOKENS {
        return None;
    }
    median_of(
        samples
            .iter()
            .filter(|(_, duration)| *duration > 0)
            .map(|(output, duration)| (*output as f64 / *duration as f64) * 1000.0),
    )
}

/// Median of the measured speeds, used as the stand-in for routes with none.
/// Median rather than mean because one very fast or very slow route should not
/// move where an unmeasured route enters the ranking.
fn median_of(values: impl Iterator<Item = f64>) -> Option<f64> {
    let mut sorted: Vec<f64> = values
        .filter(|value| value.is_finite() && *value > 0.0)
        .collect();
    if sorted.is_empty() {
        return None;
    }
    sorted.sort_by(f64::total_cmp);
    let middle = sorted.len() / 2;
    Some(if sorted.len() % 2 == 0 {
        (sorted[middle - 1] + sorted[middle]) / 2.0
    } else {
        sorted[middle]
    })
}

fn observed_route_key_for_fact(
    fact: &ModelFact,
    efforts: &BTreeMap<String, CatalogEfforts>,
) -> String {
    // The shared speed overlay is built before a consumer is known. Use the
    // catalog's workload-less default to find measured speed for that model.
    let model = striatum_core::make_route_key(&fact.provider_id, &fact.model_id, None);
    let observed_variant = efforts
        .get(&model)
        .and_then(|efforts| {
            efforts
                .graded
                .as_deref()
                .or(efforts.vendor_default.as_deref())
        })
        .or(fact.variant.as_deref());
    striatum_core::make_route_key(&fact.provider_id, &fact.model_id, observed_variant)
}

pub(super) fn floored_i64(value: f64) -> Option<i64> {
    let floored = value.floor();
    (value.is_finite() && floored >= i64::MIN as f64 && floored < i64::MAX as f64)
        .then_some(floored as i64)
}

pub(super) fn stored_token_count(value: f64) -> Option<i64> {
    (value >= 0.0).then(|| floored_i64(value)).flatten()
}

pub(super) fn stored_output_tokens(value: f64) -> Option<i64> {
    stored_token_count(value).filter(|tokens| *tokens > 0)
}

impl SqliteRouteStateStore {
    pub(super) fn overlay_observed_speed(
        &self,
        facts: Vec<ModelFact>,
        efforts: &BTreeMap<String, CatalogEfforts>,
        now: f64,
        pricing: &striatum_core::RoutePricing,
    ) -> RouteStateResult<Vec<ModelFact>> {
        self.overlay_observed_speed_using(facts, efforts, pricing, |routes| {
            self.get_observed_speeds(routes, now)
        })
    }

    fn overlay_observed_speed_using(
        &self,
        facts: Vec<ModelFact>,
        efforts: &BTreeMap<String, CatalogEfforts>,
        pricing: &striatum_core::RoutePricing,
        read_speeds: impl FnOnce(&BTreeSet<String>) -> RouteStateResult<HashMap<String, f64>>,
    ) -> RouteStateResult<Vec<ModelFact>> {
        // Multiple catalog facts can share a model's measured default speed.
        // Deduplicating here prevents repeated seeks without consulting usage for keys.
        let observed_route_keys = facts
            .iter()
            .map(|fact| observed_route_key_for_fact(fact, efforts))
            .collect::<BTreeSet<_>>();
        let observed_speeds = read_speeds(&observed_route_keys)?;
        // A route with too few samples has NO speed, which is not the same as being
        // slow - but `scores.speed` carries 0.0 for both, and 0.0 is the worst value
        // the tie-break can hold. That tie-break decides the whole effectively-free
        // bucket, so an unmeasured route loses every comparison it enters, and
        // winning one is the only way it is ever run and measured. A model could
        // therefore never earn its own speed (live: 231 of 291 catalog rows sit at
        // 0.0, among them routes with the best elo on their price tier).
        //
        // Standing in for the unknown with the MEDIAN of what is measured breaks the
        // deadlock without inventing an advantage: a new route enters as ordinary
        // rather than as worst, gets picked when its price and quality justify it,
        // and replaces the stand-in with its own observation after the sample floor.
        // Falling back to the catalog number first keeps a hand-seeded speed
        // authoritative over a fleet median.
        let median_observed_speed = median_of(observed_speeds.values().copied());
        let mut overlaid = Vec::with_capacity(facts.len());
        for mut fact in facts {
            let observed_route_key = observed_route_key_for_fact(&fact, efforts);
            if let Some(speed) = observed_speeds.get(&observed_route_key) {
                fact.scores.speed = *speed;
            } else if fact.scores.speed <= 0.0 {
                if let Some(median) = median_observed_speed {
                    fact.scores.speed = median;
                    fact.speed_is_fleet_median = true;
                }
            }
            pricing.overlay_multipliers(&mut fact);
            overlaid.push(fact);
        }
        Ok(overlaid)
    }

    pub fn get_facts_with_observed_speed_and_generation(
        &self,
        now: f64,
        pricing: &striatum_core::RoutePricing,
    ) -> RouteStateResult<(Arc<CatalogFactsSnapshot>, Vec<ModelFact>)> {
        let snapshot = self.get_selection_catalog()?;
        let facts =
            self.overlay_observed_speed(snapshot.facts.clone(), &snapshot.efforts, now, pricing)?;
        Ok((snapshot, facts))
    }

    /// Capture the same speed overlay with one SQL execution for the whole catalog.
    pub fn get_facts_with_batched_observed_speed(
        &self,
        now: f64,
        pricing: &striatum_core::RoutePricing,
    ) -> RouteStateResult<(Arc<CatalogFactsSnapshot>, Vec<ModelFact>)> {
        let snapshot = self.get_selection_catalog()?;
        let facts = self.overlay_observed_speed_using(
            snapshot.facts.clone(),
            &snapshot.efforts,
            pricing,
            |routes| {
                self.get_batched_speed_aggregates(routes, now)
                    .map(speeds_from_aggregates)
            },
        )?;
        Ok((snapshot, facts))
    }

    /// Observations for an already captured catalog. Apply the saved or draft
    /// settings after reading the observations, not before.
    pub fn observed_catalog_facts(
        &self,
        snapshot: &CatalogFactsSnapshot,
        now: f64,
    ) -> RouteStateResult<Vec<ModelFact>> {
        self.overlay_observed_speed(
            snapshot.facts.clone(),
            &snapshot.efforts,
            now,
            &Default::default(),
        )
    }

    /// Fetch each effective catalog route through its own bounded index seek while
    /// retaining one store call, connection checkout, and prepared statement.
    pub(super) fn get_observed_speed_aggregates(
        &self,
        observed_route_keys: &BTreeSet<String>,
        now: f64,
    ) -> RouteStateResult<Vec<ObservedSpeedAggregate>> {
        if observed_route_keys.is_empty() {
            return Ok(Vec::new());
        }
        self.store
            .with_read(|c: &Connection| {
                let mut stmt = c.prepare(OBSERVED_SPEED_SAMPLES_SQL)?;
                let mut aggregates = Vec::with_capacity(observed_route_keys.len());
                for route_key in observed_route_keys {
                    let samples = stmt
                        .query_map(
                            params![
                                route_key,
                                (now - OBSERVED_SPEED_WINDOW_MS).floor() as i64,
                                now.floor() as i64,
                                USAGE_MIN_OUTPUT_TOKENS.floor() as i64,
                                USAGE_MIN_DURATION_MS.floor() as i64,
                                OBSERVED_SPEED_SAMPLE_LIMIT,
                                "standard",
                                "standard",
                            ],
                            |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?)),
                        )?
                        .collect::<rusqlite::Result<Vec<_>>>()?;
                    if let Some(aggregate) = speed_aggregate(route_key, &samples) {
                        aggregates.push(aggregate);
                    }
                }
                Ok(aggregates)
            })
            .map_err(err)
    }

    pub(super) fn get_observed_speeds(
        &self,
        observed_route_keys: &BTreeSet<String>,
        now: f64,
    ) -> RouteStateResult<HashMap<String, f64>> {
        self.get_observed_speed_aggregates(observed_route_keys, now)
            .map(speeds_from_aggregates)
    }

    fn get_batched_speed_aggregates(
        &self,
        observed_route_keys: &BTreeSet<String>,
        now: f64,
    ) -> RouteStateResult<Vec<ObservedSpeedAggregate>> {
        if observed_route_keys.is_empty() {
            return Ok(Vec::new());
        }
        let keys = serde_json::to_string(observed_route_keys).map_err(err)?;
        self.store
            .with_read(|conn: &Connection| {
                let mut statement = conn.prepare(BATCHED_SPEED_SAMPLES_SQL)?;
                let rows = statement.query_map(
                    params![
                        keys,
                        (now - OBSERVED_SPEED_WINDOW_MS).floor() as i64,
                        now.floor() as i64,
                        USAGE_MIN_OUTPUT_TOKENS.floor() as i64,
                        USAGE_MIN_DURATION_MS.floor() as i64,
                        OBSERVED_SPEED_SAMPLE_LIMIT,
                        "standard",
                        "standard",
                    ],
                    |row| {
                        let route_key: String = row.get(0)?;
                        let samples: Vec<(i64, i64)> =
                            serde_json::from_str(&row.get::<_, String>(1)?).map_err(|error| {
                                rusqlite::Error::FromSqlConversionFailure(
                                    1,
                                    rusqlite::types::Type::Text,
                                    Box::new(error),
                                )
                            })?;
                        Ok(speed_aggregate(&route_key, &samples))
                    },
                )?;
                rows.filter_map(Result::transpose).collect()
            })
            .map_err(err)
    }
}

fn speed_aggregate(route_key: &str, samples: &[(i64, i64)]) -> Option<ObservedSpeedAggregate> {
    (!samples.is_empty()).then(|| ObservedSpeedAggregate {
        route_key: route_key.to_owned(),
        sample_count: samples.len() as i64,
        output_tokens: samples.iter().map(|(output, _)| output).sum(),
        duration_ms: samples.iter().map(|(_, duration)| duration).sum(),
        speed: observed_speed_from_samples(samples),
    })
}

fn speeds_from_aggregates(aggregates: Vec<ObservedSpeedAggregate>) -> HashMap<String, f64> {
    aggregates
        .into_iter()
        .filter_map(|aggregate| aggregate.speed.map(|speed| (aggregate.route_key, speed)))
        .collect()
}

impl SqliteRouteStateStore {
    /// Insert generation timing without changing usage or task totals.
    /// A repeated sample id is a no-op, even when the redelivery contains different data.
    /// Returns whether a new sample met the minimum token and duration thresholds.
    pub fn record_speed_sample_delivery(
        &self,
        sample: &striatum_core::usage_facts::SpeedSampleObservation,
    ) -> RouteStateResult<bool> {
        let Some(observed_at) = floored_i64(sample.observed_at) else {
            return Ok(false);
        };
        let Some(output) = stored_output_tokens(sample.output_tokens).filter(|n| *n > 0) else {
            return Ok(false);
        };
        let Some(duration) = floored_i64(sample.duration_ms).filter(|n| *n > 0) else {
            return Ok(false);
        };
        if sample.id.trim().is_empty()
            || sample.route_key.trim().is_empty()
            || sample.provider_id.trim().is_empty()
            || sample.model_id.trim().is_empty()
        {
            return Ok(false);
        }
        let (population_tier, population_speed) =
            striatum_core::usage_facts::speed_sample_population(
                sample.service_tier.as_deref(),
                sample.speed.as_deref(),
            );
        let inserted = self
            .store
            .with_conn(|c: &Connection| {
                c.execute(
                    "INSERT INTO model_route_speed_samples
                 (id, route_key, provider_id, model_id, variant, service_tier, speed,
                  output_tokens, reasoning_tokens, duration_ms, observed_at,
                  population_service_tier, population_speed)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)
                 ON CONFLICT(id) DO NOTHING",
                    params![
                        sample.id,
                        sample.route_key,
                        sample.provider_id,
                        sample.model_id,
                        sample.variant,
                        sample.service_tier,
                        sample.speed,
                        output,
                        sample.reasoning_tokens.and_then(stored_token_count),
                        duration,
                        observed_at,
                        population_tier,
                        population_speed
                    ],
                )
            })
            .map_err(err)?;
        Ok(inserted > 0
            && output >= USAGE_MIN_OUTPUT_TOKENS as i64
            && duration >= USAGE_MIN_DURATION_MS as i64)
    }

    /// Read one served-tier/speed population. The catalog overlay uses standard/standard.
    pub fn get_observed_speed_for_tier(
        &self,
        route_key: &str,
        service_tier: Option<&str>,
        speed: Option<&str>,
        now: f64,
    ) -> RouteStateResult<Option<f64>> {
        let (population_tier, population_speed) =
            striatum_core::usage_facts::speed_sample_population(service_tier, speed);
        self.store
            .with_conn(|c: &Connection| {
                let mut stmt = c.prepare(OBSERVED_SPEED_SAMPLES_SQL)?;
                let samples = stmt
                    .query_map(
                        params![
                            route_key,
                            (now - OBSERVED_SPEED_WINDOW_MS).floor() as i64,
                            now.floor() as i64,
                            USAGE_MIN_OUTPUT_TOKENS as i64,
                            USAGE_MIN_DURATION_MS as i64,
                            OBSERVED_SPEED_SAMPLE_LIMIT,
                            population_tier,
                            population_speed,
                        ],
                        |r| Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?)),
                    )?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                Ok(observed_speed_from_samples(&samples))
            })
            .map_err(err)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store_open::tests::{observed_speed_test_store, remove_observed_speed_test_store};

    const OBSERVED_SPEED_WINDOW_ORACLE: &str = "WITH ranked_samples AS (
       SELECT route_key, output_tokens, duration_ms,
              ROW_NUMBER() OVER (
                PARTITION BY route_key ORDER BY observed_at DESC
              ) AS sample_rank
       FROM model_route_speed_samples
       WHERE observed_at > ?1
         AND observed_at <= ?2
         AND output_tokens >= ?3
         AND duration_ms >= ?4
     )
     SELECT route_key, COUNT(*), SUM(output_tokens), SUM(duration_ms)
     FROM ranked_samples
     WHERE sample_rank <= ?5
     GROUP BY route_key";

    fn insert_usage_row(
        store: &SqliteRouteStateStore,
        id: &str,
        route_key: &str,
        output_tokens: i64,
        duration_ms: i64,
        observed_at: i64,
    ) {
        store
            .store
            .with_conn(|connection| {
                connection.execute(
                    "INSERT INTO model_route_speed_samples
                       (id, route_key, provider_id, model_id,
                        output_tokens, duration_ms, observed_at, population_service_tier, population_speed)
                     VALUES (?1, ?2, 'test', 'model', ?3, ?4, ?5, 'standard', 'standard')",
                    params![id, route_key, output_tokens, duration_ms, observed_at],
                )
            })
            .unwrap();
    }

    fn old_observed_speed_aggregates(
        store: &SqliteRouteStateStore,
        now: f64,
    ) -> Vec<ObservedSpeedAggregate> {
        let mut aggregates = store
            .store
            .with_conn(|connection| {
                let mut statement = connection.prepare(OBSERVED_SPEED_WINDOW_ORACLE)?;
                let rows = statement.query_map(
                    params![
                        (now - OBSERVED_SPEED_WINDOW_MS).floor() as i64,
                        now.floor() as i64,
                        USAGE_MIN_OUTPUT_TOKENS.floor() as i64,
                        USAGE_MIN_DURATION_MS.floor() as i64,
                        OBSERVED_SPEED_SAMPLE_LIMIT,
                    ],
                    |row| {
                        Ok(ObservedSpeedAggregate {
                            route_key: row.get(0)?,
                            sample_count: row.get(1)?,
                            output_tokens: row.get(2)?,
                            duration_ms: row.get(3)?,
                            // The SQL oracle checks row selection only; the speed is
                            // compared separately after `without_speed`.
                            speed: None,
                        })
                    },
                )?;
                rows.collect::<rusqlite::Result<Vec<_>>>()
            })
            .unwrap();
        aggregates.sort_by(|left, right| left.route_key.cmp(&right.route_key));
        aggregates
    }

    /// Drop the computed speed so bounded-seek aggregates can be compared with the
    /// SQL oracle, which reproduces row selection and sums but not the median.
    fn without_speed(aggregates: &[ObservedSpeedAggregate]) -> Vec<ObservedSpeedAggregate> {
        aggregates
            .iter()
            .map(|aggregate| ObservedSpeedAggregate {
                speed: None,
                ..aggregate.clone()
            })
            .collect()
    }

    #[test]
    fn bounded_observed_speed_aggregates_match_the_shipped_window_oracle() {
        let (path, store) = observed_speed_test_store("equivalence");
        let now = OBSERVED_SPEED_WINDOW_MS + 10_000.0;
        let window_start = (now - OBSERVED_SPEED_WINDOW_MS) as i64;
        let route_keys = BTreeSet::from([
            "test/more-than-limit".to_string(),
            "test/exactly-limit".to_string(),
            "test/insufficient".to_string(),
            "test/zero-eligible".to_string(),
        ]);

        for index in 0..25_i64 {
            insert_usage_row(
                &store,
                &format!("more-{index}"),
                "test/more-than-limit",
                1_000 + index,
                1_000,
                window_start + 100 + index,
            );
        }
        for index in 0..OBSERVED_SPEED_SAMPLE_LIMIT {
            insert_usage_row(
                &store,
                &format!("exact-{index}"),
                "test/exactly-limit",
                2_000,
                1_000,
                window_start + 200 + index,
            );
        }
        for index in 0..(OBSERVED_SPEED_MIN_SAMPLES as i64 - 1) {
            insert_usage_row(
                &store,
                &format!("insufficient-{index}"),
                "test/insufficient",
                3_000,
                1_000,
                window_start + 300 + index,
            );
        }

        insert_usage_row(
            &store,
            "more-outside-window",
            "test/more-than-limit",
            50_000,
            1_000,
            window_start - 1,
        );
        insert_usage_row(
            &store,
            "more-below-token-floor",
            "test/more-than-limit",
            USAGE_MIN_OUTPUT_TOKENS as i64 - 1,
            1_000,
            window_start + 1_000,
        );
        insert_usage_row(
            &store,
            "more-below-duration-floor",
            "test/more-than-limit",
            50_000,
            USAGE_MIN_DURATION_MS as i64 - 1,
            window_start + 1_001,
        );
        insert_usage_row(
            &store,
            "zero-outside-window",
            "test/zero-eligible",
            50_000,
            1_000,
            window_start - 1,
        );
        insert_usage_row(
            &store,
            "zero-below-token-floor",
            "test/zero-eligible",
            USAGE_MIN_OUTPUT_TOKENS as i64 - 1,
            1_000,
            window_start + 1_100,
        );
        insert_usage_row(
            &store,
            "zero-below-duration-floor",
            "test/zero-eligible",
            50_000,
            USAGE_MIN_DURATION_MS as i64 - 1,
            window_start + 1_101,
        );

        let expected = old_observed_speed_aggregates(&store, now);
        let actual = store
            .get_observed_speed_aggregates(&route_keys, now)
            .unwrap();
        assert_eq!(without_speed(&actual), expected);
        let sample_count = |route_key: &str| {
            actual
                .iter()
                .find(|aggregate| aggregate.route_key == route_key)
                .unwrap()
                .sample_count
        };
        assert_eq!(
            sample_count("test/more-than-limit"),
            OBSERVED_SPEED_SAMPLE_LIMIT
        );
        assert_eq!(
            sample_count("test/exactly-limit"),
            OBSERVED_SPEED_SAMPLE_LIMIT
        );
        assert_eq!(
            sample_count("test/insufficient"),
            OBSERVED_SPEED_MIN_SAMPLES as i64 - 1
        );

        let trusted = store.get_observed_speeds(&route_keys, now).unwrap();
        assert_eq!(trusted.len(), 2);
        assert!(trusted.contains_key("test/more-than-limit"));
        assert!(trusted.contains_key("test/exactly-limit"));
        assert!(!trusted.contains_key("test/insufficient"));
        assert!(!trusted.contains_key("test/zero-eligible"));

        drop(store);
        remove_observed_speed_test_store(&path);
    }

    #[test]
    fn batched_observed_speed_preserves_the_bounded_indexed_sample_windows() {
        let (path, store) = observed_speed_test_store("batched-speed");
        let now = OBSERVED_SPEED_WINDOW_MS + 10_000.0;
        let start = (now - OBSERVED_SPEED_WINDOW_MS) as i64;
        let end = now as i64;
        let routes = BTreeSet::from([
            "test/quoted\"/route".into(),
            "test/bounds".into(),
            "test/empty".into(),
        ]);
        assert!(store
            .get_batched_speed_aggregates(&BTreeSet::new(), now)
            .unwrap()
            .is_empty());
        assert!(store
            .get_batched_speed_aggregates(&routes, now)
            .unwrap()
            .is_empty());
        for i in 0..(OBSERVED_SPEED_SAMPLE_LIMIT + 10) {
            insert_usage_row(
                &store,
                &format!("tie-{i}"),
                "test/quoted\"/route",
                1000 + i,
                1000,
                end - 1,
            );
        }
        for (i, at) in [start, start + 1, end, end + 1].into_iter().enumerate() {
            insert_usage_row(
                &store,
                &format!("boundary-{i}"),
                "test/bounds",
                1000 + i as i64,
                1000,
                at,
            );
        }
        for (id, tier, speed) in [("tier", "fast", "standard"), ("speed", "standard", "fast")] {
            insert_usage_row(&store, id, "test/bounds", 3000, 1000, end);
            store.store.with_conn(|conn| conn.execute(
                "UPDATE model_route_speed_samples SET population_service_tier=?1, population_speed=?2 WHERE id=?3",
                params![tier, speed, id],
            )).unwrap();
        }
        let expected = store.get_observed_speed_aggregates(&routes, now).unwrap();
        let actual = store.get_batched_speed_aggregates(&routes, now).unwrap();
        assert_eq!(actual, expected);
        assert_eq!(actual.len(), 2);
        assert_eq!(actual[0].sample_count, 2);
        assert_eq!(actual[0].output_tokens, 2003);
        assert_eq!(actual[1].sample_count, OBSERVED_SPEED_SAMPLE_LIMIT);

        let (plan, bytecode) = store
            .store
            .with_read(|conn: &Connection| {
                let args = params![
                    "[]",
                    start,
                    end,
                    100,
                    100,
                    OBSERVED_SPEED_SAMPLE_LIMIT,
                    "standard",
                    "standard"
                ];
                let mut query_plan =
                    conn.prepare(&format!("EXPLAIN QUERY PLAN {BATCHED_SPEED_SAMPLES_SQL}"))?;
                let plan = query_plan
                    .query_map(args, |row| row.get::<_, String>(3))?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                let args = params![
                    "[]",
                    start,
                    end,
                    100,
                    100,
                    OBSERVED_SPEED_SAMPLE_LIMIT,
                    "standard",
                    "standard"
                ];
                let mut instructions =
                    conn.prepare(&format!("EXPLAIN {BATCHED_SPEED_SAMPLES_SQL}"))?;
                let bytecode = instructions
                    .query_map(args, |row| row.get::<_, String>(1))?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                Ok((plan, bytecode))
            })
            .unwrap();
        assert!(
            plan.iter()
                .any(|step| step.contains("CORRELATED SCALAR SUBQUERY")),
            "{plan:?}"
        );
        assert!(plan.iter().any(|step| step.contains("SEARCH model_route_speed_samples USING INDEX model_route_speed_samples_route_tier_observed_idx") && step.contains("route_key=?") && step.contains("observed_at>? AND observed_at<?")), "{plan:?}");
        assert!(
            plan.iter().all(|step| !step.contains("TEMP B-TREE")),
            "{plan:?}"
        );
        assert!(
            bytecode
                .iter()
                .any(|instruction| instruction == "DecrJumpZero"),
            "sampling loop must stop after LIMIT: {bytecode:?}"
        );
        drop(store);
        remove_observed_speed_test_store(&path);
    }

    #[test]
    fn observed_speed_excludes_the_start_of_its_trailing_window() {
        let (path, store) = observed_speed_test_store("window-bounds");
        let now = OBSERVED_SPEED_WINDOW_MS + 10_000.0;
        let window_start = (now - OBSERVED_SPEED_WINDOW_MS) as i64;
        insert_usage_row(
            &store,
            "at-start",
            "test/bounds",
            2_000,
            1_000,
            window_start,
        );
        insert_usage_row(
            &store,
            "after-start",
            "test/bounds",
            2_000,
            1_000,
            window_start + 1,
        );

        let aggregates = store
            .get_observed_speed_aggregates(&BTreeSet::from(["test/bounds".to_string()]), now)
            .unwrap();
        assert_eq!(aggregates.len(), 1);
        assert_eq!(
            aggregates[0].sample_count, 1,
            "the row exactly seven days old is outside the speed window"
        );

        drop(store);
        remove_observed_speed_test_store(&path);
    }
}
