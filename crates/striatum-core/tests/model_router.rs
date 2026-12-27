//! Test-vectors ported from the Alfonso TS plugin
//! (`src/features/model-routing/model-router.test.ts`). Same inputs/outputs as
//! the TS suite; this is the behavioral-parity proof for the port. The
//! seed-backed cases (TS `describe("model facts seed")`) land with the
//! The seed-backed catalog test cases are a fixed subset; all other TypeScript
//! suite cases are included below.

use std::collections::HashSet;

use std::collections::HashMap;

use striatum_core::model_facts::{
    make_route_key, Confidence, ModelFact, ModelPromptDefaults, ModelRequirements, ModelRoute,
    ModelScores, ReasoningEffort, ScoreProvenance,
};
use striatum_core::model_facts_seed::model_facts_seed;
use striatum_core::model_router::{
    admit_routes, admit_routes_with_score_policy, evaluate_model_route_with_concurrency,
    price_selection_shortlist, select_model_route, select_model_route_with_config,
    select_model_route_with_profiles, ModelRouteStateSnapshot, PricingMode, RequiredCapabilities,
    RouteFailureReason, RouteRuntimeState, RouteTaskProfiles, SelectModelRouteInput,
};
use striatum_core::task_profile::{ProfileLevel, TaskProfile, TokenVector};

#[path = "model_router/identity_ranking_tests.rs"]
mod identity_ranking_tests;
use striatum_core::{
    select_panel_with_availability, AvailabilitySubstrate, ClassPanelPolicy, ExclusionPolicy,
    ModelMetric, OverqualificationConfig, PanelCauseReason, PanelClass, PanelOrder,
    PanelSelectionContext, PanelShortfallCode, PanelSpec, RoutingConfig, SelectPanelInput,
    SelectedPanel, ADEQUACY_FLOOR, DEFAULT_OVERQUALIFICATION, DEFAULT_ROUTING_CONFIG,
    MIN_BEST_EFFORT_ADEQUACY,
};

/// Selection with the over-qualification term switched off, for tests of
/// pricing and tie-breaks the term is not about. Their fixtures put every
/// route at the request frontier and ask for iq 40-50, so every route carries
/// the same term (surplus 50-60), which lifts all of them out of the
/// effectively-free bucket and adds itself to the selection cost they assert.
fn select_without_overqualification(
    input: SelectModelRouteInput<'_>,
) -> Result<
    striatum_core::model_router::SelectedModelRoute,
    striatum_core::model_router::NoRouteError,
> {
    let config = RoutingConfig {
        overqualification: OverqualificationConfig {
            base: 0.0,
            ..DEFAULT_OVERQUALIFICATION
        },
        ..DEFAULT_ROUTING_CONFIG
    };
    select_model_route_with_config(input, &config)
}

// ── builders mirroring the TS test helpers ──────────────────────────────────

#[derive(Default)]
struct FactBuilder {
    provider_id: String,
    model_id: String,
    variant: Option<String>,
    scores: ModelScores,
    context_window: Option<f64>,
    cost_tier: Option<f64>,
    cost_per_m_tok_out: Option<f64>,
    supports_vision: Option<bool>,
    prompt_defaults: Option<ModelPromptDefaults>,
    confidence: Option<Confidence>,
}

/// `fact({ providerID, modelID, scores, ...partial })`: confidence defaults to curated.
fn fact(b: FactBuilder) -> ModelFact {
    ModelFact {
        billing_plane: None,
        auth_methods: None,
        login_methods_documented: false,
        speed_is_fleet_median: false,
        decommissioned: false,
        provider_id: b.provider_id,
        model_id: b.model_id,
        variant: b.variant,
        family: None,
        scores: b.scores,
        context_window: b.context_window,
        max_output_tokens: None,
        cost_tier: b.cost_tier,
        cost_per_m_tok_out: b.cost_per_m_tok_out,
        input_rate: None,
        cache_read_rate: None,
        cache_write_rate: None,
        reasoning_rate: None,
        supports_vision: b.supports_vision,
        supports_tool_use: None,
        prompt_defaults: b.prompt_defaults,
        confidence: b.confidence.unwrap_or(Confidence::Curated),
        notes: None,
        speed_multiplier: None,
        subscription_multiplier: None,
        score_provenance: ScoreProvenance::Curated,
        eq_source: None,
        upstream_status: None,
        model_type: None,
        model_kind: None,
        mode_of: None,
        named_only: false,
    }
}

fn scores(elo: f64, eq: f64, speed: f64) -> ModelScores {
    ModelScores { elo, eq, speed }
}

fn req(iq: f64, eq: f64) -> ModelRequirements {
    ModelRequirements { iq, eq }
}

fn availability_of(facts: &[ModelFact]) -> striatum_core::RouteSet {
    facts.iter().map(ModelFact::route_id).collect()
}

#[derive(Default)]
struct Extra<'a> {
    available_models: Option<striatum_core::RouteSet>,
    runtime_snapshot: Option<ModelRouteStateSnapshot>,
    required_capabilities: Option<striatum_core::model_router::RequiredCapabilities>,
    is_subscription_route: Option<Box<dyn Fn(&ModelRoute) -> bool + 'a>>,
    min_best_effort_adequacy: Option<f64>,
    prefer_prompt_cache: bool,
    providers_without_prompt_cache: HashSet<String>,
}

fn input<'a>(
    facts: Vec<ModelFact>,
    requirements: ModelRequirements,
    extra: Extra<'a>,
) -> SelectModelRouteInput<'a> {
    let available_models = extra
        .available_models
        .unwrap_or_else(|| availability_of(&facts));
    SelectModelRouteInput {
        target_agent: "mason".to_string(),
        target_is_head: false,
        requirements,
        available_models,
        facts,
        runtime_snapshot: extra.runtime_snapshot,
        exclude_route_keys: Vec::new(),
        computed_operator_exclusions: Vec::new(),
        operator_exclude_keys: Vec::new(),
        required_capabilities: extra.required_capabilities,
        is_subscription_route: extra.is_subscription_route,
        min_best_effort_adequacy: extra.min_best_effort_adequacy,
        prefer_prompt_cache: extra.prefer_prompt_cache,
        providers_without_prompt_cache: extra.providers_without_prompt_cache,
        providers_without_cache_write_reports: HashSet::new(),
    }
}

#[test]
fn only_classifier_decision_admission_can_use_unscored_rows_and_report_their_cooldown() {
    for kind in [None, Some("decision"), Some("classifier")] {
        let mut model = fact(FactBuilder {
            provider_id: "fixture".into(),
            model_id: "unscored".into(),
            confidence: Some(Confidence::Unknown),
            ..Default::default()
        });
        model.score_provenance = ScoreProvenance::Unscored;
        model.model_kind = kind.map(str::to_owned);
        let key = "fixture/unscored";
        let route = |allow_unscored_decisions, runtime_snapshot| {
            let input = input(
                vec![model.clone()],
                req(0.0, 0.0),
                Extra {
                    required_capabilities: Some(RequiredCapabilities {
                        vision: None,
                        min_context: Some(0.0),
                    }),
                    runtime_snapshot,
                    ..Default::default()
                },
            );
            evaluate_model_route_with_concurrency(
                input,
                &DEFAULT_ROUTING_CONFIG,
                None,
                &[],
                &Default::default(),
                &Default::default(),
                None,
                None,
                allow_unscored_decisions,
            )
        };
        for allow in [false, true] {
            if allow && kind.is_some() {
                let selected = route(true, None).unwrap();
                let candidate = &selected.score.candidates[0];
                assert!(candidate.eligible);
                assert_eq!((candidate.elo, candidate.eq), (0.0, 0.0));
                assert_eq!(
                    (candidate.elo_source, candidate.eq_source),
                    ("unscored", "unscored")
                );
                let cooldown = ModelRouteStateSnapshot {
                    now: 10.0,
                    by_route: HashMap::from([(
                        striatum_core::RouteId::from_parts("fixture", "unscored", None)
                            .to_owned_id(),
                        RouteRuntimeState {
                            cooldown_until: Some(20.0),
                            ..Default::default()
                        },
                    )]),
                    ..Default::default()
                };
                let refusal = route(true, Some(cooldown)).unwrap_err();
                assert_eq!(refusal.rejected[0].reason, "cooldown_active");
                assert_eq!(
                    refusal
                        .adequate_blockers
                        .iter()
                        .find(|(route, _)| route.legacy_route_key() == key)
                        .map(|(_, reset)| reset),
                    Some(&Some(20.0))
                );
                assert_eq!(refusal.earliest_reset, Some(20.0));
            } else {
                let refusal = route(allow, None).unwrap_err();
                let expected = kind.map_or_else(
                    || "unscored_awaiting_placement".to_string(),
                    |kind| format!("not_chat_kind:{kind}"),
                );
                assert_eq!(refusal.rejected[0].reason, expected);
            }
        }
    }
}

#[test]
fn specialist_catalog_types_only_bypass_chat_admission_for_classifiers() {
    for (model_type, serves_classifier) in [
        ("decision", true),
        ("classifier", true),
        ("extraction", false),
    ] {
        let mut model = fact(FactBuilder {
            provider_id: "fixture".into(),
            model_id: "specialist".into(),
            ..Default::default()
        });
        model.model_type = Some(model_type.into());
        model.model_kind = Some("decision".into());
        let facts = [model];
        for classifier in [false, true] {
            let result = admit_routes_with_score_policy(
                &facts,
                None,
                ExclusionPolicy::caller_only(&[]),
                &[],
                None,
                &availability_of(&facts),
                &req(0.0, 0.0),
                &DEFAULT_ROUTING_CONFIG,
                &Default::default(),
                classifier,
            );
            if classifier && serves_classifier {
                assert_eq!(result.admitted.len(), 1, "{model_type}");
            } else {
                assert!(result.admitted.is_empty(), "{model_type}");
                assert_eq!(
                    result.rejected[0].reason,
                    format!("not_chat_model:{model_type}")
                );
            }
        }
    }
}

#[test]
fn availability_identity_request_capacity_admits_all_efforts_but_not_its_slash_sibling() {
    let mut small = fact(FactBuilder {
        provider_id: "p".into(),
        model_id: "team".into(),
        ..Default::default()
    });
    small.variant = Some("small".into());
    let mut large = small.clone();
    large.variant = Some("large".into());
    let slash = fact(FactBuilder {
        provider_id: "p".into(),
        model_id: "team/small".into(),
        ..Default::default()
    });
    let facts = [small, large, slash];
    let available =
        striatum_core::RouteSet::from_capacities([striatum_core::CapacityId::from_parts(
            "p", "team",
        )
        .to_owned_id()]);
    let outcome = striatum_core::admit_routes(
        &facts,
        None,
        ExclusionPolicy::none(),
        None,
        &available,
        &req(0.0, 0.0),
        &DEFAULT_ROUTING_CONFIG,
    );
    let admitted: Vec<_> = outcome
        .admitted
        .iter()
        .map(|row| row.route.id().as_view())
        .collect();
    assert_eq!(admitted, [facts[0].route_id(), facts[1].route_id()]);
    assert_eq!(outcome.rejected.len(), 1);
    assert_eq!(outcome.rejected[0].reason, "not_available");
}

// ── exclusion spec-list semantics ───────────────────────────────────────────

#[test]
fn provider_wide_exclusion_spec_rejects_every_model_on_the_provider() {
    // Red-proof for the k3 sidekick incident: a bare provider entry must
    // exclude all of that provider's routes in admission (module-side panel
    // and sidekick seats), not only in TS-side availability filtering where
    // the spec classifier already applied it.
    let quota = fact(FactBuilder {
        provider_id: "kimi-for-coding".into(),
        model_id: "k3".into(),
        scores: scores(55.0, 1900.0, 50.0),
        ..Default::default()
    });
    let cheap = fact(FactBuilder {
        provider_id: "ollama-cloud".into(),
        model_id: "deepseek-v4-flash".into(),
        scores: scores(42.0, 1200.0, 113.0),
        ..Default::default()
    });
    let mut in1 = input(
        vec![quota.clone(), cheap.clone()],
        req(20.0, 0.0),
        Extra::default(),
    );
    in1.exclude_route_keys = vec!["kimi-for-coding".into()];
    let r = select_model_route(in1).expect("cheap route survives");
    assert_eq!(r.model.model_id, "deepseek-v4-flash");

    // Negation re-admits a specific model: spec-list semantics end to end.
    let mut in2 = input(vec![quota, cheap], req(20.0, 0.0), Extra::default());
    in2.operator_exclude_keys = vec![
        "kimi-for-coding".to_string(),
        "ollama-cloud".to_string(),
        "-kimi-for-coding/k3".to_string(),
    ];
    let r = select_model_route(in2).expect("negated route survives");
    assert_eq!(r.model.model_id, "k3");
}

// ── quality threshold (gate) ────────────────────────────────────────────────

fn fast() -> ModelFact {
    // Lower-Elo fast route: clears low demand but fails the high request bar.
    fact(FactBuilder {
        provider_id: "p".into(),
        model_id: "fast".into(),
        scores: scores(42.0, 1450.0, 200.0),
        ..Default::default()
    })
}
fn smart() -> ModelFact {
    // Higher-Elo route clears the high request bar.
    fact(FactBuilder {
        provider_id: "p".into(),
        model_id: "smart".into(),
        scores: scores(60.0, 1950.0, 60.0),
        ..Default::default()
    })
}

#[test]
fn high_iq_requirement_only_clears_the_high_iq_route() {
    let r = select_model_route(input(
        vec![fast(), smart()],
        req(90.0, 10.0),
        Extra::default(),
    ))
    .unwrap();
    assert_eq!(r.model.model_id, "smart");
}

#[test]
fn speed_breaks_ties_among_equal_cost_models_clearing_the_bar() {
    let r = select_model_route(input(
        vec![fast(), smart()],
        req(20.0, 0.0),
        Extra::default(),
    ))
    .unwrap();
    assert_eq!(r.model.model_id, "fast");
}

#[test]
fn speed_can_never_pull_a_sub_bar_model_in() {
    // The model's iq score (34) is well below the requirement-80 target of about 50.5 on the default iq anchors, so its high speed must not make it eligible.
    let weak_fast = fact(FactBuilder {
        provider_id: "p".into(),
        model_id: "weakfast".into(),
        scores: scores(34.0, 1450.0, 300.0),
        ..Default::default()
    });
    let r = select_model_route(input(
        vec![weak_fast, smart()],
        req(80.0, 0.0),
        Extra::default(),
    ))
    .unwrap();
    assert_eq!(r.model.model_id, "smart");
}

#[test]
fn requirement_0_excludes_a_metric_from_the_quality_gate() {
    let r = select_model_route(input(
        vec![fast(), smart()],
        req(80.0, 0.0),
        Extra::default(),
    ))
    .unwrap();
    assert!(!r
        .score
        .metrics
        .contains_key(&striatum_core::ModelMetric::Eq));
    assert_eq!(r.model.model_id, "smart");
}

// ── cost-primary ordering (cost > speed) ────────────────────────────────────

#[test]
fn among_models_clearing_the_bar_the_cheapest_wins() {
    let expensive_strong = fact(FactBuilder {
        provider_id: "p".into(),
        model_id: "expensive".into(),
        scores: scores(62.0, 1900.0, 60.0),
        cost_per_m_tok_out: Some(25.0),
        ..Default::default()
    });
    let cheap_adequate = fact(FactBuilder {
        provider_id: "p".into(),
        model_id: "cheap".into(),
        scores: scores(60.0, 1750.0, 60.0),
        cost_per_m_tok_out: Some(2.0),
        ..Default::default()
    });
    let r = select_model_route(input(
        vec![expensive_strong, cheap_adequate],
        req(80.0, 20.0),
        Extra::default(),
    ))
    .unwrap();
    assert_eq!(r.model.model_id, "cheap");
}

#[test]
fn invariant_faster_pricier_never_beats_cheaper_slower() {
    let fast_pricey = fact(FactBuilder {
        provider_id: "p".into(),
        model_id: "fastpricey".into(),
        scores: scores(60.0, 1750.0, 220.0),
        cost_per_m_tok_out: Some(12.0),
        ..Default::default()
    });
    let slow_cheap = fact(FactBuilder {
        provider_id: "p".into(),
        model_id: "slowcheap".into(),
        scores: scores(60.0, 1750.0, 40.0),
        cost_per_m_tok_out: Some(2.0),
        ..Default::default()
    });
    let r = select_model_route(input(
        vec![fast_pricey, slow_cheap],
        req(80.0, 20.0),
        Extra::default(),
    ))
    .unwrap();
    assert_eq!(r.model.model_id, "slowcheap");
}

#[test]
fn gather_cache_preference_partitions_without_changing_cost_order() {
    let ollama = fact(FactBuilder {
        provider_id: "ollama-cloud".into(),
        model_id: "cheap".into(),
        scores: scores(60.0, 1750.0, 60.0),
        cost_per_m_tok_out: Some(1.0),
        ..Default::default()
    });
    let cache_capable = fact(FactBuilder {
        provider_id: "openai".into(),
        model_id: "cached".into(),
        scores: scores(60.0, 1750.0, 60.0),
        cost_per_m_tok_out: Some(8.0),
        ..Default::default()
    });

    let unflagged = select_model_route(input(
        vec![ollama.clone(), cache_capable.clone()],
        req(80.0, 20.0),
        Extra::default(),
    ))
    .unwrap();
    assert_eq!(unflagged.model.provider_id, "ollama-cloud");

    let mut flagged = Extra {
        prefer_prompt_cache: true,
        ..Default::default()
    };
    flagged
        .providers_without_prompt_cache
        .insert("ollama-cloud".into());
    let preferred = select_model_route(input(
        vec![ollama.clone(), cache_capable],
        req(80.0, 20.0),
        flagged,
    ))
    .unwrap();
    assert_eq!(preferred.model.provider_id, "openai");

    let only_uncached = select_model_route(input(
        vec![ollama],
        req(80.0, 20.0),
        Extra {
            prefer_prompt_cache: true,
            providers_without_prompt_cache: HashSet::from(["ollama-cloud".into()]),
            ..Default::default()
        },
    ))
    .unwrap();
    assert_eq!(only_uncached.model.provider_id, "ollama-cloud");
}

#[test]
fn subscription_routes_with_different_list_prices_no_longer_tie() {
    // Regression this task exists for: subscription coverage used to collapse
    // every route's cost to 0, so a $6/Mtok flagship and a $0.28/Mtok flash model
    // tied at cost 0 and the SPEED tiebreak (not price) chose between them — which
    // is how routine work landed on the flagship. The flagship below is the faster
    // route, so under the old collapse it won the speed tiebreak; pricing now comes
    // from each route's own fact, so the cheaper list price wins the cost step even
    // though both routes are subscription-covered.
    let flagship = fact(FactBuilder {
        provider_id: "alibaba-token-plan".into(),
        model_id: "qwen3.8-max-preview".into(),
        scores: scores(60.0, 1750.0, 300.0),
        cost_per_m_tok_out: Some(6.0),
        ..Default::default()
    });
    let flash = fact(FactBuilder {
        provider_id: "google".into(),
        model_id: "gemini-flash".into(),
        scores: scores(60.0, 1750.0, 40.0),
        cost_per_m_tok_out: Some(0.28),
        ..Default::default()
    });
    let extra = Extra {
        is_subscription_route: Some(Box::new(|_: &ModelRoute| true)),
        ..Default::default()
    };
    let r = select_model_route(input(vec![flagship, flash], req(80.0, 20.0), extra)).unwrap();
    // Cheaper list price wins the cost step despite being the slower route.
    assert_eq!(r.model.model_id, "gemini-flash");
    assert!(
        (r.score.objective.cost - 0.28 / 30.0).abs() < 1e-9,
        "flash should be priced at its real list price, got {}",
        r.score.objective.cost
    );
}

#[test]
fn cheapness_cannot_select_below_the_quality_bar() {
    let strong = fact(FactBuilder {
        provider_id: "p".into(),
        model_id: "strong".into(),
        scores: scores(60.0, 1750.0, 70.0),
        cost_per_m_tok_out: Some(25.0),
        ..Default::default()
    });
    let weak_cheap = fact(FactBuilder {
        provider_id: "p".into(),
        model_id: "weakcheap".into(),
        scores: scores(38.0, 1100.0, 90.0),
        cost_per_m_tok_out: Some(0.3),
        ..Default::default()
    });
    let r = select_model_route(input(
        vec![strong, weak_cheap],
        req(80.0, 30.0),
        Extra::default(),
    ))
    .unwrap();
    assert_eq!(r.model.model_id, "strong");
}

/// A subscription route with no pressure reading says so: the quota term below
/// turns both "measured as idle" and "nothing measured" into the same 0.0, so
/// the explanation is the only place a reader can tell them apart.
#[test]
fn a_subscription_route_without_a_pressure_reading_says_the_signal_is_absent() {
    let sub = fact(FactBuilder {
        provider_id: "opencode-go".into(),
        model_id: "qwen3.7-max".into(),
        scores: scores(60.0, 1800.0, 90.0),
        ..Default::default()
    });
    let extra = Extra {
        is_subscription_route: Some(Box::new(|route: &ModelRoute| {
            route.id().capacity().provider() == "opencode-go"
        })),
        runtime_snapshot: Some(ModelRouteStateSnapshot {
            now: 1_000_000.0,
            ..Default::default()
        }),
        ..Default::default()
    };
    let r = select_model_route(input(vec![sub], req(80.0, 20.0), extra)).unwrap();
    assert!(
        r.explanation
            .iter()
            .any(|e| e == "quota signal: none (no reading)"),
        "explanation was {:?}",
        r.explanation
    );
}

/// The arm the old predicate could never reach. It keyed on a `governing_window`
/// that nothing in production wrote, so the absent-signal line printed on EVERY
/// subscription route - 411 of 411 decisions in 24h, including routes carrying a
/// real pressure value from the same snapshot. A route whose pressure IS known
/// must not claim its signal is missing.
#[test]
fn a_subscription_route_with_a_pressure_reading_does_not_claim_the_signal_is_absent() {
    let sub = fact(FactBuilder {
        provider_id: "opencode-go".into(),
        model_id: "qwen3.7-max".into(),
        scores: scores(60.0, 1800.0, 90.0),
        ..Default::default()
    });
    let mut by_capacity = std::collections::HashMap::new();
    by_capacity.insert(
        striatum_core::CapacityId::from_parts("opencode-go", "qwen3.7-max").to_owned_id(),
        RouteRuntimeState {
            quota_pressure: Some(0.4),
            ..Default::default()
        },
    );
    let extra = Extra {
        is_subscription_route: Some(Box::new(|route: &ModelRoute| {
            route.id().capacity().provider() == "opencode-go"
        })),
        runtime_snapshot: Some(ModelRouteStateSnapshot {
            now: 1_000_000.0,
            by_capacity,
            ..Default::default()
        }),
        ..Default::default()
    };
    let r = select_model_route(input(vec![sub], req(80.0, 20.0), extra)).unwrap();
    assert!(
        !r.explanation
            .iter()
            .any(|e| e.starts_with("quota signal: none")),
        "a known pressure must not read as an absent signal: {:?}",
        r.explanation
    );
    assert!(
        r.explanation.iter().any(|e| e.starts_with("quota +")),
        "the pressure must reach the objective: {:?}",
        r.explanation
    );
}

// ── anchored (not min/max) normalization ────────────────────────────────────

#[test]
fn quota_exhaustion_does_not_change_the_request_frontier() {
    let top = fact(FactBuilder {
        provider_id: "p".into(),
        model_id: "top".into(),
        scores: scores(1_838.0, 2_100.0, 60.0),
        ..Default::default()
    });
    let luna = fact(FactBuilder {
        provider_id: "p".into(),
        model_id: "luna".into(),
        scores: scores(1_621.0, 1_900.0, 160.0),
        ..Default::default()
    });
    let facts = vec![top, luna];
    let available = availability_of(&facts);
    let requirements = req(70.0, 0.0);
    let baseline = admit_routes(
        &facts,
        None,
        ExclusionPolicy::default(),
        None,
        &available,
        &requirements,
        &DEFAULT_ROUTING_CONFIG,
    );
    let quota = snapshot_with_quota_exhausted("p/top", 5_000.0);
    let pressured = admit_routes(
        &facts,
        Some(&quota),
        ExclusionPolicy::default(),
        None,
        &available,
        &requirements,
        &DEFAULT_ROUTING_CONFIG,
    );

    assert_eq!(baseline.top_routable.elo, 1_838.0);
    assert_eq!(pressured.top_routable.elo, 1_838.0);
    let baseline_luna = baseline
        .admitted
        .iter()
        .find(|route| route.route.id().legacy_route_key() == "p/luna")
        .unwrap();
    let pressured_luna = pressured
        .admitted
        .iter()
        .find(|route| route.route.id().legacy_route_key() == "p/luna")
        .unwrap();
    assert_eq!(baseline_luna.adequacy, pressured_luna.adequacy);
}

// ── admission filters ───────────────────────────────────────────────────────

#[test]
fn runtime_availability_preserves_frontier_without_admitting_blocked_routes() {
    use striatum_core::model_router::{
        admit_routes_with_availability, select_model_route_with_availability, CredentialRefusalMark,
    };

    let facts: Vec<_> = [
        ("top", 1_800.0),
        ("weak", 500.0),
        ("pin-only", 9_000.0),
        ("unreachable", 8_000.0),
    ]
    .into_iter()
    .map(|(model, elo)| {
        fact(FactBuilder {
            provider_id: "p".into(),
            model_id: model.into(),
            scores: scores(elo, elo, 60.0),
            ..Default::default()
        })
    })
    .collect();
    let operator = vec!["p/pin-only".to_string()];
    let available = striatum_core::RouteSet::from_capacities(
        ["top", "weak", "pin-only"]
            .map(|model| striatum_core::CapacityId::from_parts("p", model).to_owned_id()),
    );
    let demand = req(90.0, 0.0);
    let baseline = admit_routes_with_availability(
        &facts,
        None,
        ExclusionPolicy {
            operator: &operator,
            computed_operator: &[],
            caller: &[],
        },
        &[],
        None,
        &available,
        &demand,
        &DEFAULT_ROUTING_CONFIG,
        &Default::default(),
    );
    let baseline_weak = &baseline
        .admitted
        .iter()
        .find(|r| r.route.id().legacy_route_key() == "p/weak")
        .unwrap()
        .adequacy;
    assert_eq!(baseline.top_routable.elo, 1_800.0);
    assert!(baseline_weak.adequacy < MIN_BEST_EFFORT_ADEQUACY);

    for (detail, refusal, keep_available) in [
        (None, None, false),
        (Some("account_pool_reserve_limited"), None, false),
        (
            Some("explicit_provider_pool_exhausted: no free key"),
            None,
            true,
        ),
        (None, Some("credential_unentitled"), false),
        (None, Some("credential_billing_exhausted"), false),
    ] {
        let mut snapshot = ModelRouteStateSnapshot::default();
        for model in ["top", "pin-only"] {
            snapshot.by_route.insert(
                striatum_core::RouteId::from_parts("p", model, None).to_owned_id(),
                RouteRuntimeState {
                    statically_routable: Some(true),
                    credential_refusal: refusal.map(|reason| CredentialRefusalMark {
                        reason,
                        credential_ids: vec!["credential:top".into()],
                    }),
                    ..Default::default()
                },
            );
        }
        let mut current = available.clone();
        if !keep_available {
            current.remove_row(striatum_core::RouteId::from_parts("p", "top", None));
        }
        let mut rejections = striatum_core::AvailabilityRejections::default();
        if let Some(detail) = detail {
            rejections.insert_row(
                striatum_core::RouteId::from_parts("p", "top", None),
                detail.to_string(),
            );
        }
        let blocked = admit_routes_with_availability(
            &facts,
            Some(&snapshot),
            ExclusionPolicy {
                operator: &operator,
                computed_operator: &[],
                caller: &[],
            },
            &[],
            None,
            &current,
            &demand,
            &DEFAULT_ROUTING_CONFIG,
            &rejections,
        );
        assert_eq!(blocked.top_routable, baseline.top_routable);
        assert_eq!(
            &blocked
                .admitted
                .iter()
                .find(|r| r.route.id().legacy_route_key() == "p/weak")
                .unwrap()
                .adequacy,
            baseline_weak
        );
        assert_eq!(blocked.admitted.len(), 1);
        let rejection = blocked
            .rejected
            .iter()
            .find(|r| r.route_id.legacy_route_key() == "p/top")
            .unwrap();
        assert_eq!(rejection.reason, refusal.unwrap_or("not_available"));
        assert_eq!(rejection.detail.as_deref(), detail);
        assert_eq!(
            rejection.credential_ids,
            if refusal.is_some() {
                vec!["credential:top"]
            } else {
                vec![]
            }
        );
        assert!(blocked
            .rejected
            .iter()
            .any(|r| r.route_id.legacy_route_key() == "p/pin-only"
                && r.reason == "excluded_by_operator"));
        assert!(blocked
            .rejected
            .iter()
            .any(|r| r.route_id.legacy_route_key() == "p/unreachable"
                && r.reason == "not_available"
                && r.detail.is_none()));
        let mut request = input(
            facts.clone(),
            demand,
            Extra {
                available_models: Some(current),
                runtime_snapshot: Some(snapshot),
                ..Default::default()
            },
        );
        request.operator_exclude_keys = operator.clone();
        let error = select_model_route_with_availability(
            request,
            &DEFAULT_ROUTING_CONFIG,
            None,
            &[],
            &rejections,
        )
        .unwrap_err();
        assert_eq!(error.reason, RouteFailureReason::AllRoutesInadequate);
    }
}

fn strong_25() -> ModelFact {
    fact(FactBuilder {
        provider_id: "p".into(),
        model_id: "strong".into(),
        scores: scores(58.0, 1750.0, 70.0),
        cost_per_m_tok_out: Some(25.0),
        ..Default::default()
    })
}
fn weak_cheap() -> ModelFact {
    fact(FactBuilder {
        provider_id: "p".into(),
        model_id: "weakcheap".into(),
        scores: scores(38.0, 1100.0, 90.0),
        cost_per_m_tok_out: Some(0.3),
        ..Default::default()
    })
}

#[test]
fn confirmed_cooldown_blocks_a_route() {
    let now = 1_000_000.0;
    let mut by_route = std::collections::HashMap::new();
    by_route.insert(
        striatum_core::RouteId::from_parts("p", "strong", None).to_owned_id(),
        RouteRuntimeState {
            cooldown_until: Some(now + 60_000.0),
            ..Default::default()
        },
    );
    let snapshot = ModelRouteStateSnapshot {
        now,
        by_route,
        ..Default::default()
    };
    let r = select_model_route(input(
        vec![strong_25(), weak_cheap()],
        req(20.0, 10.0),
        Extra {
            runtime_snapshot: Some(snapshot),
            ..Default::default()
        },
    ))
    .unwrap();
    assert_eq!(r.model.model_id, "weakcheap");
    assert_eq!(
        r.rejected
            .iter()
            .find(|x| x.route_id.legacy_route_key() == "p/strong")
            .map(|x| x.reason.as_str()),
        Some("cooldown_active")
    );
}

#[test]
fn confirmed_quota_exhaustion_blocks_a_route() {
    let now = 1_000_000.0;
    let mut by_capacity = std::collections::HashMap::new();
    by_capacity.insert(
        striatum_core::CapacityId::from_parts("p", "strong").to_owned_id(),
        RouteRuntimeState {
            quota_exhausted_until: Some(now + 60_000.0),
            ..Default::default()
        },
    );
    let snapshot = ModelRouteStateSnapshot {
        now,
        by_capacity,
        ..Default::default()
    };
    let r = select_model_route(input(
        vec![strong_25(), weak_cheap()],
        req(20.0, 10.0),
        Extra {
            runtime_snapshot: Some(snapshot),
            ..Default::default()
        },
    ))
    .unwrap();
    assert_eq!(r.model.model_id, "weakcheap");
}

#[test]
fn undefined_route_telemetry_does_not_erase_capacity_quota_blocks() {
    let now = 1_000_000.0;
    let route_key = striatum_core::RouteId::from_parts("p", "strong", None).to_owned_id();
    let mut by_capacity = std::collections::HashMap::new();
    by_capacity.insert(
        striatum_core::CapacityId::from_parts("p", "strong").to_owned_id(),
        RouteRuntimeState {
            quota_exhausted_until: Some(now + 60_000.0),
            ..Default::default()
        },
    );
    let mut by_route = std::collections::HashMap::new();
    // quota_exhausted_until: undefined (None), success_ema: 0.9: must not erase the capacity block.
    by_route.insert(
        route_key,
        RouteRuntimeState {
            quota_exhausted_until: None,
            success_ema: Some(0.9),
            ..Default::default()
        },
    );
    let snapshot = ModelRouteStateSnapshot {
        now,
        by_route,
        by_capacity,
        ..Default::default()
    };
    let r = select_model_route(input(
        vec![strong_25(), weak_cheap()],
        req(20.0, 10.0),
        Extra {
            runtime_snapshot: Some(snapshot),
            ..Default::default()
        },
    ))
    .unwrap();
    assert_eq!(r.model.model_id, "weakcheap");
}

// ── soft quota pressure (objective) ─────────────────────────────────────────

#[test]
fn expired_route_deadlines_do_not_mask_live_capacity_blocks() {
    let now = 50.0;
    let route_key = striatum_core::RouteId::from_parts("p", "strong", None).to_owned_id();
    let capacity_key = striatum_core::CapacityId::from_parts("p", "strong").to_owned_id();
    let snapshot = ModelRouteStateSnapshot {
        now,
        by_route: std::collections::HashMap::from([(
            route_key,
            RouteRuntimeState {
                cooldown_until: Some(10.0),
                quota_exhausted_until: Some(10.0),
                ..Default::default()
            },
        )]),
        by_capacity: std::collections::HashMap::from([(
            capacity_key,
            RouteRuntimeState {
                cooldown_until: Some(100.0),
                quota_exhausted_until: Some(100.0),
                ..Default::default()
            },
        )]),
        ..Default::default()
    };

    let selected = select_model_route(input(
        vec![strong_25(), weak_cheap()],
        req(20.0, 10.0),
        Extra {
            runtime_snapshot: Some(snapshot),
            ..Default::default()
        },
    ))
    .unwrap();

    assert_eq!(selected.model.model_id, "weakcheap");
}

#[test]
fn soft_quota_pressure_shifts_selection_to_unpressured_peer() {
    let a = fact(FactBuilder {
        provider_id: "p".into(),
        model_id: "aa".into(),
        scores: scores(60.0, 1800.0, 60.0),
        cost_per_m_tok_out: Some(5.0),
        ..Default::default()
    });
    let b = fact(FactBuilder {
        provider_id: "p".into(),
        model_id: "bb".into(),
        scores: scores(60.0, 1800.0, 60.0),
        cost_per_m_tok_out: Some(5.0),
        ..Default::default()
    });
    let now = 1_000_000.0;
    let mut by_capacity = std::collections::HashMap::new();
    by_capacity.insert(
        striatum_core::CapacityId::from_parts("p", "aa").to_owned_id(),
        RouteRuntimeState {
            quota_pressure: Some(1.0),
            ..Default::default()
        },
    );
    let snapshot = ModelRouteStateSnapshot {
        now,
        by_capacity,
        ..Default::default()
    };
    let r = select_model_route(input(
        vec![a, b],
        req(80.0, 20.0),
        Extra {
            runtime_snapshot: Some(snapshot),
            ..Default::default()
        },
    ))
    .unwrap();
    assert_eq!(r.model.model_id, "bb");
}

// ── best-effort when nothing clears ─────────────────────────────────────────

#[test]
fn extreme_demand_returns_most_capable_never_strands() {
    let top = fact(FactBuilder {
        provider_id: "p".into(),
        model_id: "top".into(),
        scores: scores(100.0, 2_000.0, 40.0),
        ..Default::default()
    });
    let weak = fact(FactBuilder {
        provider_id: "p".into(),
        model_id: "weak".into(),
        scores: scores(30.0, 1100.0, 40.0),
        ..Default::default()
    });
    let less = fact(FactBuilder {
        provider_id: "p".into(),
        model_id: "less".into(),
        scores: scores(20.0, 900.0, 40.0),
        ..Default::default()
    });
    let r = select_model_route(input(
        vec![top, weak, less],
        req(100.0, 80.0),
        Extra {
            min_best_effort_adequacy: Some(0.0),
            runtime_snapshot: Some(snapshot_with_quota_exhausted("p/top", 2_000.0)),
            ..Extra::default()
        },
    ))
    .unwrap();
    assert_eq!(r.model.model_id, "weak");
    assert!(r
        .explanation
        .iter()
        .any(|line| line.contains("best-effort")));
}

// ── typed failures ──────────────────────────────────────────────────────────

fn ok_fact() -> ModelFact {
    fact(FactBuilder {
        provider_id: "p".into(),
        model_id: "ok".into(),
        scores: scores(55.0, 1700.0, 90.0),
        ..Default::default()
    })
}

#[test]
fn no_available_model_typed_failure() {
    let extra = Extra {
        available_models: Some(Default::default()),
        ..Default::default()
    };
    let err = select_model_route(input(vec![ok_fact()], req(50.0, 10.0), extra)).unwrap_err();
    assert_eq!(err.reason, RouteFailureReason::NoAvailableModel);
}

#[test]
fn invalid_requirements_out_of_range_typed_failure() {
    let err =
        select_model_route(input(vec![ok_fact()], req(101.0, 10.0), Extra::default())).unwrap_err();
    assert_eq!(err.reason, RouteFailureReason::InvalidRequirements);
}

#[test]
fn all_zero_requirements_without_required_capability_invalid() {
    let err =
        select_model_route(input(vec![ok_fact()], req(0.0, 0.0), Extra::default())).unwrap_err();
    assert_eq!(err.reason, RouteFailureReason::InvalidRequirements);
}

#[test]
fn mixed_rejections_classify_as_quota_cooldown() {
    let now = 1_000_000.0;
    let a = fact(FactBuilder {
        provider_id: "p".into(),
        model_id: "blocked".into(),
        scores: scores(60.0, 1800.0, 90.0),
        ..Default::default()
    });
    let b = fact(FactBuilder {
        provider_id: "p".into(),
        model_id: "loggedout".into(),
        scores: scores(60.0, 1800.0, 90.0),
        ..Default::default()
    });
    let mut by_capacity = std::collections::HashMap::new();
    by_capacity.insert(
        striatum_core::CapacityId::from_parts("p", "blocked").to_owned_id(),
        RouteRuntimeState {
            quota_exhausted_until: Some(now + 60_000.0),
            ..Default::default()
        },
    );
    let snapshot = ModelRouteStateSnapshot {
        now,
        by_capacity,
        ..Default::default()
    };
    let available =
        striatum_core::RouteSet::from_capacities([striatum_core::CapacityId::from_parts(
            "p", "blocked",
        )
        .to_owned_id()]);
    let extra = Extra {
        available_models: Some(available),
        runtime_snapshot: Some(snapshot),
        ..Default::default()
    };
    let err = select_model_route(input(vec![a, b], req(80.0, 20.0), extra)).unwrap_err();
    assert_eq!(err.reason, RouteFailureReason::QuotaOrCooldownExhausted);
}

// ── required capabilities ───────────────────────────────────────────────────

#[test]
fn vision_requirement_admits_only_vision_capable() {
    let vision_model = fact(FactBuilder {
        provider_id: "p".into(),
        model_id: "vision".into(),
        scores: scores(30.0, 1200.0, 60.0),
        supports_vision: Some(true),
        ..Default::default()
    });
    let text_model = fact(FactBuilder {
        provider_id: "p".into(),
        model_id: "text".into(),
        scores: scores(60.0, 1900.0, 200.0),
        supports_vision: Some(false),
        ..Default::default()
    });
    let extra = Extra {
        required_capabilities: Some(striatum_core::model_router::RequiredCapabilities {
            vision: Some(true),
            min_context: None,
        }),
        ..Default::default()
    };
    let r =
        select_model_route(input(vec![vision_model, text_model], req(0.0, 0.0), extra)).unwrap();
    assert_eq!(r.model.model_id, "vision");
}

#[test]
fn min_context_filters_small_context_models() {
    let small = fact(FactBuilder {
        provider_id: "p".into(),
        model_id: "small".into(),
        scores: scores(60.0, 1800.0, 90.0),
        context_window: Some(8_000.0),
        ..Default::default()
    });
    let big = fact(FactBuilder {
        provider_id: "p".into(),
        model_id: "big".into(),
        scores: scores(55.0, 1700.0, 90.0),
        context_window: Some(1_000_000.0),
        ..Default::default()
    });
    let extra = Extra {
        required_capabilities: Some(striatum_core::model_router::RequiredCapabilities {
            vision: None,
            min_context: Some(200_000.0),
        }),
        ..Default::default()
    };
    let r = select_model_route(input(vec![small, big], req(60.0, 10.0), extra)).unwrap();
    assert_eq!(r.model.model_id, "big");
}

// ── unknown facts ───────────────────────────────────────────────────────────

#[test]
fn positive_min_context_rejects_unknown_context() {
    let unknown_context = fact(FactBuilder {
        provider_id: "p".into(),
        model_id: "unknown-context".into(),
        scores: scores(60.0, 1800.0, 90.0),
        context_window: None,
        ..Default::default()
    });
    let result = select_model_route(input(
        vec![unknown_context],
        req(0.0, 0.0),
        Extra {
            required_capabilities: Some(striatum_core::model_router::RequiredCapabilities {
                vision: None,
                min_context: Some(1.0),
            }),
            ..Default::default()
        },
    ));

    assert_eq!(
        result.unwrap_err().reason,
        RouteFailureReason::ContextTooSmall
    );
}

#[test]
fn unknown_fact_candidate_loses_to_known_adequate_peer() {
    let known = fact(FactBuilder {
        provider_id: "p".into(),
        model_id: "known".into(),
        scores: scores(58.0, 1800.0, 90.0),
        confidence: Some(Confidence::Curated),
        cost_per_m_tok_out: Some(5.0),
        ..Default::default()
    });
    let unknown = fact(FactBuilder {
        provider_id: "p".into(),
        model_id: "unknown".into(),
        scores: scores(58.0, 1800.0, 90.0),
        confidence: Some(Confidence::Unknown),
        cost_per_m_tok_out: Some(5.0),
        ..Default::default()
    });
    let r = select_model_route(input(
        vec![known, unknown],
        req(70.0, 20.0),
        Extra::default(),
    ))
    .unwrap();
    assert_eq!(r.model.model_id, "known");
}

#[test]
fn unknown_fact_candidate_wins_when_only_option() {
    let unknown = fact(FactBuilder {
        provider_id: "p".into(),
        model_id: "only".into(),
        scores: scores(55.0, 1700.0, 90.0),
        confidence: Some(Confidence::Unknown),
        ..Default::default()
    });
    let r = select_model_route(input(vec![unknown], req(60.0, 10.0), Extra::default())).unwrap();
    assert_eq!(r.model.model_id, "only");
}

// ── determinism & prompt params ─────────────────────────────────────────────

#[test]
fn deterministic_tie_break_stable_by_route_key() {
    let a = fact(FactBuilder {
        provider_id: "p".into(),
        model_id: "aaa".into(),
        scores: scores(55.0, 1700.0, 160.0),
        cost_per_m_tok_out: Some(5.0),
        ..Default::default()
    });
    let b = fact(FactBuilder {
        provider_id: "p".into(),
        model_id: "bbb".into(),
        scores: scores(55.0, 1700.0, 160.0),
        cost_per_m_tok_out: Some(5.0),
        ..Default::default()
    });
    let r1 = select_model_route(input(
        vec![a.clone(), b.clone()],
        req(60.0, 40.0),
        Extra::default(),
    ))
    .unwrap();
    let r2 = select_model_route(input(vec![b, a], req(60.0, 40.0), Extra::default())).unwrap();
    assert_eq!(
        r1.route_id.legacy_route_key(),
        r2.route_id.legacy_route_key()
    );
    assert_eq!(r1.model.model_id, "aaa");
}

#[test]
fn prompt_defaults_variant_reasoning_from_selected_fact() {
    let m = fact(FactBuilder {
        provider_id: "openai".into(),
        model_id: "gpt-5.4".into(),
        variant: Some("high".into()),
        scores: scores(57.0, 1585.0, 75.0),
        prompt_defaults: Some(ModelPromptDefaults {
            variant: Some("high".into()),
            temperature: None,
            reasoning_effort: Some(ReasoningEffort::High),
        }),
        ..Default::default()
    });
    let r = select_model_route(input(vec![m], req(80.0, 20.0), Extra::default())).unwrap();
    assert_eq!(r.prompt_params.variant.as_deref(), Some("high"));
    assert_eq!(r.prompt_params.reasoning_effort.as_deref(), Some("high"));
    assert_eq!(r.route_id.legacy_route_key(), "openai/gpt-5.4/high");
    assert!(r.explanation.iter().any(|l| l.contains("elo:")));
}

// ── subscription cost model ─────────────────────────────────────────────────

#[test]
fn subscription_coverage_is_reported_but_does_not_zero_cost() {
    // A subscription route is no longer free for selection: it is priced at its
    // real list price, so a cheap metered route beats an expensive subscription
    // route. The subscription coverage is still reported in the explanation.
    let cheap_metered = fact(FactBuilder {
        provider_id: "metered".into(),
        model_id: "cheap".into(),
        scores: scores(55.0, 1500.0, 60.0),
        cost_per_m_tok_out: Some(1.0),
        ..Default::default()
    });
    let pricy_sub = fact(FactBuilder {
        provider_id: "sub".into(),
        model_id: "pricy".into(),
        scores: scores(55.0, 1500.0, 60.0),
        cost_per_m_tok_out: Some(25.0),
        ..Default::default()
    });
    let extra = Extra {
        is_subscription_route: Some(Box::new(|route: &ModelRoute| {
            route.id().capacity().provider() == "sub"
        })),
        ..Default::default()
    };
    let r =
        select_model_route(input(vec![cheap_metered, pricy_sub], req(40.0, 0.0), extra)).unwrap();
    // The cheap metered route wins on real price; the subscription is NOT zeroed.
    assert_eq!(r.route_id.legacy_route_key(), "metered/cheap");
    assert!(r.score.selection_cost > 0.0);
}

#[test]
fn subscription_coverage_appears_in_the_explanation_of_a_winning_sub_route() {
    // When a subscription route genuinely wins (here it is the only adequate route),
    // the explanation names its subscription coverage and its real price.
    let pricy_sub = fact(FactBuilder {
        provider_id: "sub".into(),
        model_id: "pricy".into(),
        scores: scores(55.0, 1500.0, 60.0),
        cost_per_m_tok_out: Some(25.0),
        ..Default::default()
    });
    let extra = Extra {
        is_subscription_route: Some(Box::new(|route: &ModelRoute| {
            route.id().capacity().provider() == "sub"
        })),
        ..Default::default()
    };
    let r = select_model_route(input(vec![pricy_sub], req(40.0, 0.0), extra)).unwrap();
    assert_eq!(r.route_id.legacy_route_key(), "sub/pricy");
    let explanation = r.explanation.join("\n");
    assert!(
        explanation.contains("subscription-covered"),
        "{explanation}"
    );
    assert!(explanation.contains("list $25/Mtok"), "{explanation}");
}

#[test]
fn without_subscription_predicate_cheap_metered_wins() {
    let cheap_metered = fact(FactBuilder {
        provider_id: "metered".into(),
        model_id: "cheap".into(),
        scores: scores(55.0, 1500.0, 60.0),
        cost_per_m_tok_out: Some(1.0),
        ..Default::default()
    });
    let pricy_sub = fact(FactBuilder {
        provider_id: "sub".into(),
        model_id: "pricy".into(),
        scores: scores(55.0, 1500.0, 60.0),
        cost_per_m_tok_out: Some(25.0),
        ..Default::default()
    });
    let r = select_model_route(input(
        vec![cheap_metered, pricy_sub],
        req(40.0, 0.0),
        Extra::default(),
    ))
    .unwrap();
    assert_eq!(r.route_id.legacy_route_key(), "metered/cheap");
}

#[test]
fn unknown_metered_price_loses_to_known_cheap_on_primary_objective() {
    let known_cheap = fact(FactBuilder {
        provider_id: "m1".into(),
        model_id: "cheap".into(),
        scores: scores(55.0, 1500.0, 60.0),
        cost_per_m_tok_out: Some(1.0),
        ..Default::default()
    });
    let unknown_price = fact(FactBuilder {
        provider_id: "m2".into(),
        model_id: "unknown".into(),
        scores: scores(55.0, 1500.0, 60.0),
        ..Default::default()
    });
    let r = select_model_route(input(
        vec![known_cheap, unknown_price],
        req(40.0, 0.0),
        Extra::default(),
    ))
    .unwrap();
    assert_eq!(r.route_id.legacy_route_key(), "m1/cheap");
}

#[test]
fn unknown_metered_price_does_not_win_cost_proxy_tiebreak_over_known_cheap_sub() {
    let known_cheap = fact(FactBuilder {
        provider_id: "aaa".into(),
        model_id: "known".into(),
        scores: scores(55.0, 1500.0, 60.0),
        cost_per_m_tok_out: Some(1.0),
        ..Default::default()
    });
    let unknown_price = fact(FactBuilder {
        provider_id: "zzz".into(),
        model_id: "unknown".into(),
        scores: scores(55.0, 1500.0, 60.0),
        ..Default::default()
    });
    let extra = Extra {
        is_subscription_route: Some(Box::new(|_: &ModelRoute| true)),
        ..Default::default()
    };
    let r = select_without_overqualification(input(
        vec![known_cheap, unknown_price],
        req(40.0, 0.0),
        extra,
    ))
    .unwrap();
    assert_eq!(r.route_id.legacy_route_key(), "aaa/known");
}

#[test]
fn cost_proxy_tiebreak_orders_by_cheaper_if_metered_not_alphabetical() {
    let asub = fact(FactBuilder {
        provider_id: "asub".into(),
        model_id: "m".into(),
        scores: scores(55.0, 1500.0, 60.0),
        cost_per_m_tok_out: Some(25.0),
        ..Default::default()
    });
    let zsub = fact(FactBuilder {
        provider_id: "zsub".into(),
        model_id: "m".into(),
        scores: scores(55.0, 1500.0, 60.0),
        cost_per_m_tok_out: Some(2.0),
        ..Default::default()
    });
    let extra = Extra {
        is_subscription_route: Some(Box::new(|_: &ModelRoute| true)),
        ..Default::default()
    };
    let r = select_model_route(input(vec![asub, zsub], req(40.0, 0.0), extra)).unwrap();
    // Subscription coverage no longer zeroes cost, so the cheaper list price wins
    // on real price (not alphabetically, and not via a 0-cost tie).
    assert_eq!(r.route_id.legacy_route_key(), "zsub/m");
    assert!(
        r.score.selection_cost > 0.0,
        "subscription routes carry their real price, got {}",
        r.score.selection_cost
    );
}

// ── route-priced cost model (subscription multiplier + caller independence) ──

#[test]
fn pricing_is_independent_of_the_caller_subscription_list() {
    // The same route, requested with an EMPTY caller subscription list and with a
    // FULL one, must produce the same cost term: pricing is a property of the
    // route's fact, not of who asks. (This is the defect where one caller priced a
    // route at $6/Mtok and another at cost 0 for the same model and config.)
    let route = fact(FactBuilder {
        provider_id: "alibaba-token-plan".into(),
        model_id: "qwen3.8-max-preview".into(),
        scores: scores(60.0, 1750.0, 90.0),
        cost_per_m_tok_out: Some(6.0),
        ..Default::default()
    });
    let metered = select_model_route(input(
        vec![route.clone()],
        req(80.0, 20.0),
        Extra {
            is_subscription_route: Some(Box::new(|_: &ModelRoute| false)),
            ..Default::default()
        },
    ))
    .unwrap();
    let subscribed = select_model_route(input(
        vec![route],
        req(80.0, 20.0),
        Extra {
            is_subscription_route: Some(Box::new(|_: &ModelRoute| true)),
            ..Default::default()
        },
    ))
    .unwrap();
    assert_eq!(
        metered.score.objective.cost, subscribed.score.objective.cost,
        "cost term must not depend on the caller's subscription list"
    );
    assert_eq!(
        metered.score.selection_cost,
        subscribed.score.selection_cost
    );
    // The shared cost is the real list price, not zero.
    assert!((metered.score.objective.cost - 6.0 / 30.0).abs() < 1e-9);
}

#[test]
fn subscription_multiplier_halves_effective_cost() {
    let mut subsidized = fact(FactBuilder {
        provider_id: "p".into(),
        model_id: "subsidized".into(),
        scores: scores(60.0, 1750.0, 90.0),
        cost_per_m_tok_out: Some(6.0),
        ..Default::default()
    });
    subsidized.subscription_multiplier = Some(2.0);
    let unsubsidized = fact(FactBuilder {
        provider_id: "p".into(),
        model_id: "unsubsidized".into(),
        scores: scores(60.0, 1750.0, 90.0),
        cost_per_m_tok_out: Some(6.0),
        ..Default::default()
    });
    let r = select_model_route(input(
        vec![subsidized, unsubsidized],
        req(80.0, 20.0),
        Extra::default(),
    ))
    .unwrap();
    // A 2.0 multiplier halves $6 -> $3 effective, beating the $6 list-price sibling.
    assert_eq!(r.model.model_id, "subsidized");
    assert!((r.score.objective.cost - 3.0 / 30.0).abs() < 1e-9);
}

#[test]
fn default_multiplier_leaves_cost_at_list_price() {
    // No configured multiplier (None) behaves as 1.0: the route is priced at list.
    let route = fact(FactBuilder {
        provider_id: "p".into(),
        model_id: "m".into(),
        scores: scores(60.0, 1750.0, 90.0),
        cost_per_m_tok_out: Some(6.0),
        ..Default::default()
    });
    let r = select_model_route(input(vec![route], req(80.0, 20.0), Extra::default())).unwrap();
    assert!((r.score.objective.cost - 6.0 / 30.0).abs() < 1e-9);
}

#[test]
fn unknown_price_normalizes_to_maximum_cost() {
    // An absent price (no cost_per_m_tok_out, no cost_tier) maps to the maximum
    // normalized cost, never to "cheapest".
    let unknown = fact(FactBuilder {
        provider_id: "p".into(),
        model_id: "unknown".into(),
        scores: scores(55.0, 1500.0, 60.0),
        ..Default::default()
    });
    let r = select_model_route(input(vec![unknown], req(40.0, 0.0), Extra::default())).unwrap();
    assert!(
        (r.score.objective.cost - 1.0).abs() < 1e-9,
        "unknown price must normalize to max cost, got {}",
        r.score.objective.cost
    );
    // Ranking an unpriced route at the maximum is a real decision about a route
    // nobody has a price for, so the explanation says so instead of leaving a
    // reader to conclude the model is expensive.
    let explanation = r.explanation.join("\n");
    assert!(
        explanation.contains("price unknown (ranked as max)"),
        "{explanation}"
    );
}

/// Subscription coverage alone says nothing about the amount of plan consumed.
#[test]
fn unpriced_high_elo_subscription_loses_iq30_and_names_unknown_price() {
    let plan = fact(FactBuilder {
        provider_id: "meta".into(),
        model_id: "muse-wonder-full-1.0".into(),
        scores: scores(1884.0, 1620.0, 200.0),
        ..Default::default()
    });
    let metered = fact(FactBuilder {
        provider_id: "meta".into(),
        model_id: "priced-reader".into(),
        scores: scores(1808.0, 1600.0, 60.0),
        cost_per_m_tok_out: Some(0.2),
        ..Default::default()
    });
    let selected = select_model_route(input(
        vec![plan.clone(), metered],
        req(30.0, 0.0),
        Extra {
            is_subscription_route: Some(Box::new(|r| r.id().capacity().provider() == "meta")),
            ..Default::default()
        },
    ))
    .unwrap();
    assert_eq!(selected.route_id.legacy_route_key(), "meta/priced-reader");
    assert!(selected
        .explanation
        .join("\n")
        .contains("meta/muse-wonder-full-1.0: price_unknown"));
    let alone = select_model_route(input(
        vec![plan],
        req(30.0, 0.0),
        Extra {
            is_subscription_route: Some(Box::new(|_| true)),
            ..Default::default()
        },
    ))
    .unwrap();
    assert_eq!(alone.score.objective.cost, 1.0);
    assert!(alone.explanation.join("\n").contains("price unknown"));
}

#[test]
fn unknown_subscription_cannot_borrow_pool_price_or_win_a_clamped_cost_tie() {
    for price in [0.0, 1000.0] {
        let unknown = fact(FactBuilder {
            provider_id: "meta".into(),
            model_id: "unknown".into(),
            scores: scores(1884.0, 1620.0, 1000.0),
            ..Default::default()
        });
        let known = fact(FactBuilder {
            provider_id: "meta".into(),
            model_id: "priced".into(),
            scores: scores(1808.0, 1600.0, 1.0),
            cost_per_m_tok_out: Some(price),
            ..Default::default()
        });
        let selected = select_model_route(input(
            vec![unknown, known],
            req(30.0, 0.0),
            Extra {
                is_subscription_route: Some(Box::new(|_| true)),
                ..Default::default()
            },
        ))
        .unwrap();
        assert_eq!(selected.route_id.legacy_route_key(), "meta/priced");
    }
}

#[test]
fn explanation_carries_effective_list_multiplier_and_coverage() {
    let mut route = fact(FactBuilder {
        provider_id: "alibaba-token-plan".into(),
        model_id: "qwen3.8-max-preview".into(),
        scores: scores(60.0, 1750.0, 90.0),
        cost_per_m_tok_out: Some(6.0),
        ..Default::default()
    });
    let route_at_default = route.clone();
    route.subscription_multiplier = Some(2.0);
    let r = select_model_route(input(
        vec![route],
        req(80.0, 20.0),
        Extra {
            is_subscription_route: Some(Box::new(|_: &ModelRoute| true)),
            ..Default::default()
        },
    ))
    .unwrap();
    let explanation = r.explanation.join("\n");
    // Effective $3/Mtok (list $6 ÷ 2.0), the multiplier, and coverage all appear so
    // a reader can tell "cheap because subsidized" from "cheap because cheap model".
    assert!(explanation.contains("effective $3/Mtok"), "{explanation}");
    assert!(explanation.contains("list $6/Mtok"), "{explanation}");
    assert!(explanation.contains("x2 subsidy"), "{explanation}");
    assert!(
        explanation.contains("subscription-covered"),
        "{explanation}"
    );

    // A metered route at the default multiplier: effective equals list, and a
    // 1.0 multiplier is "no subsidy known", so no subsidy is reported.
    let r = select_model_route(input(
        vec![route_at_default],
        req(80.0, 20.0),
        Extra::default(),
    ))
    .unwrap();
    let explanation = r.explanation.join("\n");
    assert!(explanation.contains("effective $6/Mtok"), "{explanation}");
    assert!(!explanation.contains("subsidy"), "{explanation}");
    assert!(
        !explanation.contains("subscription-covered"),
        "{explanation}"
    );
}

// ── model facts seed (TS describe("model facts seed")) ──────────────────────

#[test]
fn seed_loads_and_every_fact_has_valid_scores() {
    let seed = model_facts_seed();
    assert!(seed.len() >= 18);
    for f in seed {
        assert!(f.scores.elo.is_finite());
        assert!(f.scores.eq.is_finite());
        assert!(f.scores.speed.is_finite());
        assert!(matches!(
            f.confidence,
            striatum_core::Confidence::Curated | striatum_core::Confidence::Unknown
        ));
    }
}

#[test]
fn iq_100_seed_selection_respects_the_adequacy_floor() {
    use striatum_core::{ModelMetric, ADEQUACY_FLOOR};

    let seed = model_facts_seed();
    let top_elo = seed
        .iter()
        .map(|fact| fact.scores.elo)
        .fold(f64::NEG_INFINITY, f64::max);
    let selected =
        select_model_route(input(seed.to_vec(), req(100.0, 0.0), Extra::default())).unwrap();
    let selected_elo = selected.score.metrics[&ModelMetric::Elo].fact;

    assert!(selected_elo >= top_elo * ADEQUACY_FLOOR);
    assert!(selected.score.adequacy >= ADEQUACY_FLOOR);
}

#[test]
fn low_demand_task_falls_to_a_cheap_adequate_seed_model() {
    let r = select_model_route(input(
        model_facts_seed().to_vec(),
        req(20.0, 0.0),
        Extra::default(),
    ))
    .unwrap();
    // must NOT pick the most expensive model for a trivial task.
    assert_ne!(r.model.model_id, "claude-opus-4-8");
    assert!(r.score.objective.cost < 0.2);
}

#[test]
fn speed_multiplier_selection_tiebreak() {
    let a = fact(FactBuilder {
        provider_id: "p".into(),
        model_id: "model-a".into(),
        scores: scores(55.0, 1700.0, 196.0),
        cost_per_m_tok_out: Some(5.0),
        ..Default::default()
    });
    let b = fact(FactBuilder {
        provider_id: "p".into(),
        model_id: "model-b".into(),
        scores: scores(55.0, 1700.0, 160.0),
        cost_per_m_tok_out: Some(5.0),
        ..Default::default()
    });

    let pricing = striatum_core::RoutePricing {
        speed_multipliers: [("p/model-a".to_string(), 0.5)].into(),
        ..Default::default()
    };

    let mut facts = vec![a, b];
    for f in &mut facts {
        let route_key = make_route_key(&f.provider_id, &f.model_id, f.variant.as_deref());
        if let Some(mult) = pricing.speed_multiplier(&route_key) {
            f.scores.speed *= mult;
            f.speed_multiplier = Some(mult);
        }
    }

    let r = select_model_route(input(facts, req(60.0, 40.0), Extra::default())).unwrap();
    assert_eq!(r.model.model_id, "model-b");
}

#[test]
fn speed_multiplier_explanation_surfaces_multiplier() {
    let a = fact(FactBuilder {
        provider_id: "p".into(),
        model_id: "model-a".into(),
        scores: scores(55.0, 1700.0, 196.0),
        cost_per_m_tok_out: Some(5.0),
        ..Default::default()
    });

    let pricing = striatum_core::RoutePricing {
        speed_multipliers: [("p/model-a".to_string(), 0.5)].into(),
        ..Default::default()
    };

    let mut facts = vec![a];
    for f in &mut facts {
        let route_key = make_route_key(&f.provider_id, &f.model_id, f.variant.as_deref());
        if let Some(mult) = pricing.speed_multiplier(&route_key) {
            f.scores.speed *= mult;
            f.speed_multiplier = Some(mult);
        }
    }

    let r = select_model_route(input(facts, req(60.0, 40.0), Extra::default())).unwrap();
    let explanation = r.explanation.join("\n");
    assert!(explanation.contains("(x0.5 configured)"));
}

// ── Tests for the best-effort adequacy band ─────────────────────────────────

/// Helper: build a snapshot with quota_exhausted_until on the given route.
fn snapshot_with_quota_exhausted(route_key: &str, until: f64) -> ModelRouteStateSnapshot {
    let mut by_route = HashMap::new();
    by_route.insert(
        striatum_core::RouteId::with_capacity(
            striatum_core::CapacityId::from_legacy_key(route_key).unwrap(),
            None,
        )
        .to_owned_id(),
        RouteRuntimeState {
            quota_exhausted_until: Some(until),
            cooldown_until: None,
            ..Default::default()
        },
    );
    ModelRouteStateSnapshot {
        now: 1000.0,
        by_route,
        by_capacity: HashMap::new(),
        ..Default::default()
    }
}

/// (a) All-blocked catalog → all_routes_inadequate with earliest reset.
/// Every admissible route is quota-blocked, so nothing even makes it to
/// best-effort. The admission filter rejects everything for quota_exhausted
/// and the result should be QuotaOrCooldownExhausted, not AllRoutesInadequate.
/// (AllRoutesInadequate only fires when admissible routes exist but all fall
/// below the band.)
#[test]
fn all_routes_quota_blocked_yields_quota_exhausted_not_all_inadequate() {
    // Two routes: both quota-blocked, so admission rejects them all.
    let good = fact(FactBuilder {
        provider_id: "p".into(),
        model_id: "good".into(),
        scores: scores(55.0, 1600.0, 80.0),
        ..Default::default()
    });
    let snapshot = snapshot_with_quota_exhausted("p/good", 2000.0);
    let err = select_model_route_with_config(
        input(
            vec![good],
            req(50.0, 0.0),
            Extra {
                runtime_snapshot: Some(snapshot),
                ..Extra::default()
            },
        ),
        &DEFAULT_ROUTING_CONFIG,
    )
    .unwrap_err();
    // Nothing admitted → QuotaOrCooldownExhausted, not AllRoutesInadequate.
    assert_eq!(err.reason, RouteFailureReason::QuotaOrCooldownExhausted);
}

/// An admissible survivor below the sanity band is rejected. The blocked top
/// route still defines the request frontier and contributes reset diagnostics.
#[test]
fn best_effort_below_band_yields_all_routes_inadequate() {
    let top = fact(FactBuilder {
        provider_id: "p".into(),
        model_id: "top".into(),
        scores: scores(1_000.0, 1500.0, 80.0),
        ..Default::default()
    });
    let weak = fact(FactBuilder {
        provider_id: "p".into(),
        model_id: "weak".into(),
        scores: scores(300.0, 1500.0, 80.0),
        ..Default::default()
    });
    let err = select_model_route_with_config(
        input(
            vec![top, weak],
            req(90.0, 0.0),
            Extra {
                runtime_snapshot: Some(snapshot_with_quota_exhausted("p/top", 2_000.0)),
                ..Extra::default()
            },
        ),
        &DEFAULT_ROUTING_CONFIG,
    )
    .unwrap_err();
    assert_eq!(err.reason, RouteFailureReason::AllRoutesInadequate);
    let best = err
        .best_rejected
        .expect("weak route is the closest survivor");
    assert_eq!(best.route_key, "p/weak");
    assert!(best.adequacy < MIN_BEST_EFFORT_ADEQUACY);
    assert_eq!(err.earliest_reset, Some(2_000.0));
}

/// A survivor whose adequacy is not a number is never the closest survivor.
/// A partial comparison called NaN equal to everything, so `max_by` returned
/// whichever route came last.
#[test]
fn best_rejected_below_band_skips_a_route_whose_adequacy_is_not_a_number() {
    let top = fact(FactBuilder {
        provider_id: "p".into(),
        model_id: "top".into(),
        scores: scores(1_000.0, 1500.0, 80.0),
        ..Default::default()
    });
    let weak = fact(FactBuilder {
        provider_id: "p".into(),
        model_id: "weak".into(),
        scores: scores(300.0, 1500.0, 80.0),
        ..Default::default()
    });
    let unscorable = fact(FactBuilder {
        provider_id: "p".into(),
        model_id: "unscorable".into(),
        scores: scores(f64::NAN, 1500.0, 80.0),
        ..Default::default()
    });
    let err = select_model_route_with_config(
        input(
            vec![top, weak, unscorable],
            req(90.0, 0.0),
            Extra {
                runtime_snapshot: Some(snapshot_with_quota_exhausted("p/top", 2_000.0)),
                ..Extra::default()
            },
        ),
        &DEFAULT_ROUTING_CONFIG,
    )
    .unwrap_err();
    assert_eq!(err.reason, RouteFailureReason::AllRoutesInadequate);
    let best = err
        .best_rejected
        .expect("weak route is the closest survivor");
    assert_eq!(best.route_key, "p/weak");
    assert!(best.adequacy.is_finite());
}

#[test]
fn below_bar_policy_refuses_retry_survivor_instead_of_best_effort() {
    let facts: Vec<_> = [
        ("openai", "strong", 1_100.0),
        ("p", "fenced", 1_000.0),
        ("pin-provider", "strong", 1_100.0),
        ("cerebras", "qwen-3.8-27b", 620.0),
    ]
    .into_iter()
    .map(|(provider, model, elo)| {
        fact(FactBuilder {
            provider_id: provider.into(),
            model_id: model.into(),
            scores: scores(elo, 1_500.0, 80.0),
            ..Default::default()
        })
    })
    .collect();
    let attempt = || {
        let mut attempt = input(
            facts.clone(),
            req(80.0, 0.0),
            Extra {
                runtime_snapshot: Some(snapshot_with_quota_exhausted("p/fenced", 2_000.0)),
                ..Extra::default()
            },
        );
        attempt.exclude_route_keys = vec!["openai".into()];
        attempt.operator_exclude_keys = vec!["pin-provider".into()];
        attempt
    };
    let selected = select_model_route_with_config(attempt(), &DEFAULT_ROUTING_CONFIG).unwrap();
    assert_eq!(
        selected.route_id.legacy_route_key(),
        "cerebras/qwen-3.8-27b"
    );
    assert!((selected.score.adequacy - 0.67).abs() < 0.01);
    assert!(selected.below_floor.is_some());

    let error = select_model_route_with_config(
        attempt(),
        &RoutingConfig {
            allow_best_effort: false,
            ..DEFAULT_ROUTING_CONFIG
        },
    )
    .unwrap_err();
    assert_eq!(error.reason, RouteFailureReason::NoAdequateRoute);
    let best = error.best_rejected.as_ref().unwrap();
    assert_eq!(best.route_key, "cerebras/qwen-3.8-27b");
    assert!((best.adequacy - 0.67).abs() < 0.01);
    assert!(error.message.contains("adequacy 0.67"), "{error}");
    assert!(
        error
            .message
            .contains(&format!("floor ({ADEQUACY_FLOOR:.2})")),
        "{error}"
    );
    for reason in [
        "openai/strong: excluded",
        "excluded_by_operator",
        "quota_exhausted",
    ] {
        assert!(error.message.contains(reason), "{error}");
    }
}

#[test]
fn below_bar_policy_requires_each_demanded_axis_to_clear() {
    let top = fact(FactBuilder {
        provider_id: "p".into(),
        model_id: "top".into(),
        scores: scores(1_000.0, 2_000.0, 80.0),
        ..Default::default()
    });
    let medium = fact(FactBuilder {
        provider_id: "p".into(),
        model_id: "medium".into(),
        scores: scores(920.0, 2_000.0, 80.0),
        ..Default::default()
    });
    let attempt = || {
        input(
            vec![top.clone(), medium.clone()],
            req(100.0, 100.0),
            Extra {
                runtime_snapshot: Some(snapshot_with_quota_exhausted("p/top", 2_000.0)),
                ..Extra::default()
            },
        )
    };
    let selected = select_model_route_with_config(attempt(), &DEFAULT_ROUTING_CONFIG).unwrap();
    assert!(selected.score.adequacy >= ADEQUACY_FLOOR);
    assert!(selected.score.metrics[&ModelMetric::Elo].fit < ADEQUACY_FLOOR);
    let error = select_model_route_with_config(
        attempt(),
        &RoutingConfig {
            allow_best_effort: false,
            ..DEFAULT_ROUTING_CONFIG
        },
    )
    .unwrap_err();
    assert_eq!(error.reason, RouteFailureReason::NoAdequateRoute);
}

/// A survivor between the floor and sanity band is returned with a warning.
#[test]
fn best_effort_in_band_gets_below_floor_warning() {
    let top = fact(FactBuilder {
        provider_id: "p".into(),
        model_id: "top".into(),
        scores: scores(1_000.0, 2_000.0, 80.0),
        ..Default::default()
    });
    let medium = fact(FactBuilder {
        provider_id: "p".into(),
        model_id: "medium".into(),
        scores: scores(700.0, 1450.0, 80.0),
        ..Default::default()
    });
    let result = select_model_route_with_config(
        input(
            vec![top, medium],
            req(70.0, 30.0),
            Extra {
                runtime_snapshot: Some(snapshot_with_quota_exhausted("p/top", 2_000.0)),
                ..Extra::default()
            },
        ),
        &DEFAULT_ROUTING_CONFIG,
    )
    .unwrap();
    assert_eq!(result.route_id.legacy_route_key(), "p/medium");
    assert!(result.score.adequacy < striatum_core::ADEQUACY_FLOOR);
    assert!(result.score.adequacy >= MIN_BEST_EFFORT_ADEQUACY);
    let warning = result.below_floor.as_ref().expect("below-floor warning");
    assert!((warning.floor - striatum_core::ADEQUACY_FLOOR).abs() < 1e-9);
    assert!((warning.adequacy - result.score.adequacy).abs() < 1e-9);
}

/// Lowering the sanity band changes refusal into an explicit best-effort pick.
#[test]
fn survivor_below_default_band_rejected_above_configured_band_selected() {
    let top = fact(FactBuilder {
        provider_id: "p".into(),
        model_id: "top".into(),
        scores: scores(1_000.0, 2_000.0, 80.0),
        ..Default::default()
    });
    let weak = fact(FactBuilder {
        provider_id: "p".into(),
        model_id: "weak".into(),
        scores: scores(400.0, 1400.0, 80.0),
        ..Default::default()
    });
    let snapshot = snapshot_with_quota_exhausted("p/top", 2_000.0);
    let err = select_model_route_with_config(
        input(
            vec![top.clone(), weak.clone()],
            req(80.0, 20.0),
            Extra {
                runtime_snapshot: Some(snapshot.clone()),
                ..Extra::default()
            },
        ),
        &DEFAULT_ROUTING_CONFIG,
    )
    .unwrap_err();
    assert_eq!(err.reason, RouteFailureReason::AllRoutesInadequate);

    let result = select_model_route_with_config(
        input(
            vec![top, weak],
            req(80.0, 20.0),
            Extra {
                min_best_effort_adequacy: Some(0.1),
                runtime_snapshot: Some(snapshot),
                ..Extra::default()
            },
        ),
        &DEFAULT_ROUTING_CONFIG,
    )
    .unwrap();
    assert_eq!(result.route_id.legacy_route_key(), "p/weak");
    assert!(result.score.adequacy < striatum_core::ADEQUACY_FLOOR);
    assert!(result.score.adequacy >= 0.1);
    assert!(result.below_floor.is_some());
}

#[test]
fn effectively_free_bucket_lets_demand_pick_the_stronger_model() {
    // The terra-at-iq-95 inversion, live 2026-08-05: with 40x subsidies both
    // terra (iq 55, $0.375 effective) and sol (iq 58, $0.75) cleared the bar at
    // a 95 demand - terra at adequacy 0.93, sol at 1.00 - and cost-primary
    // ordering handed the flagship demand to terra to save 37 imaginary cents.
    // Inside the effectively-free bucket, adequacy must decide instead. (Weaker
    // models are NOT this test's subject: past the 85 knee the saturating fit
    // curve drops a 53-iq model below the floor entirely, so the GATE excludes
    // it and the ordering never sees it - two earlier drafts asserted on that
    // shape and were vacuous, their mutation proofs green under any ordering.)
    let mut terra = fact(FactBuilder {
        provider_id: "openai".into(),
        model_id: "terra".into(),
        scores: scores(1_685.0, 1590.0, 100.0),
        cost_per_m_tok_out: Some(15.0),
        ..Default::default()
    });
    terra.subscription_multiplier = Some(40.0); // $0.375 effective
    let mut sol = fact(FactBuilder {
        provider_id: "openai".into(),
        model_id: "sol".into(),
        scores: scores(1_838.0, 1610.0, 55.0),
        cost_per_m_tok_out: Some(30.0),
        ..Default::default()
    });
    sol.subscription_multiplier = Some(40.0); // $0.75 effective

    // Anti-vacuity guard: terra must CLEAR the floor at iq 90 on its own, or
    // the gate (not the ordering under test) is what excludes it and the main
    // assertion stops meaning anything. Fails the test loudly if a future
    // anchor change pushes a 55-iq model under the floor at this demand.
    let terra_alone = select_model_route(input(
        vec![terra.clone()],
        req(90.0, 20.0),
        Extra::default(),
    ))
    .unwrap();
    assert!(
        !terra_alone.explanation.join("\n").contains("best-effort"),
        "terra must CLEAR the floor at iq 90 or this test asserts nothing about ordering"
    );

    let high = select_model_route(input(
        vec![terra.clone(), sol.clone()],
        req(90.0, 20.0),
        Extra::default(),
    ))
    .unwrap();
    assert_eq!(
        high.model.model_id, "sol",
        "inside the free bucket the demand's own quality metric decides"
    );

    // iq 30: both saturate adequacy 1.00, so the bucket falls through to the
    // speed tiebreak and the fast mid model keeps cheap-band work off the
    // flagship.
    let low = select_model_route(input(
        vec![terra.clone(), sol.clone()],
        req(30.0, 20.0),
        Extra::default(),
    ))
    .unwrap();
    assert_eq!(
        low.model.model_id, "terra",
        "when adequacy saturates for both, speed keeps cheap work on the faster model"
    );

    // Metered contrast (the bucket-boundary mutation guard): the same pair
    // WITHOUT subsidies sits far above the free threshold, so cost-primary
    // ordering must still pick the genuinely cheaper adequate route. Fails if
    // the bucket is widened to swallow real dollar differences.
    let metered = select_model_route(input(
        vec![
            fact(FactBuilder {
                provider_id: "openai".into(),
                model_id: "terra".into(),
                scores: scores(1_685.0, 1590.0, 100.0),
                cost_per_m_tok_out: Some(15.0),
                ..Default::default()
            }),
            fact(FactBuilder {
                provider_id: "openai".into(),
                model_id: "sol".into(),
                scores: scores(1_838.0, 1610.0, 55.0),
                cost_per_m_tok_out: Some(30.0),
                ..Default::default()
            }),
        ],
        req(90.0, 20.0),
        Extra::default(),
    ))
    .unwrap();
    assert_eq!(
        metered.model.model_id, "terra",
        "outside the bucket real price differences still order the pick"
    );
}

/// The AllRoutesInadequate diagnostic must report a reset the CALLER could
/// actually wait for: the earliest reset among this request's own
/// quota/cooldown rejections. A route outside the request (excluded here)
/// with an EARLIER reset must not leak into the diagnostic - a caller that
/// schedules a retry at a never-candidate's reset retries into the same
/// refusal.
#[test]
fn all_routes_inadequate_reset_is_scoped_to_the_requests_own_rejections() {
    // blocked: quota-rejected candidate (reset 5000). weak: admissible but
    // below the band, forcing AllRoutesInadequate. outsider: EXCLUDED from the
    // request entirely, carrying an earlier reset (2000) that must not win.
    let blocked = fact(FactBuilder {
        provider_id: "p".into(),
        model_id: "blocked".into(),
        scores: scores(100.0, 1600.0, 80.0),
        ..Default::default()
    });
    let weak = fact(FactBuilder {
        provider_id: "p".into(),
        model_id: "weak".into(),
        scores: scores(35.0, 1500.0, 80.0),
        ..Default::default()
    });
    let outsider = fact(FactBuilder {
        provider_id: "q".into(),
        model_id: "outsider".into(),
        scores: scores(200.0, 1600.0, 80.0),
        ..Default::default()
    });
    let mut snapshot = snapshot_with_quota_exhausted("p/blocked", 5000.0);
    snapshot.by_route.insert(
        striatum_core::RouteId::from_parts("q", "outsider", None).to_owned_id(),
        RouteRuntimeState {
            quota_exhausted_until: Some(2000.0),
            cooldown_until: None,
            ..Default::default()
        },
    );
    let mut request = input(
        vec![blocked, weak, outsider],
        req(90.0, 0.0),
        Extra {
            runtime_snapshot: Some(snapshot),
            ..Extra::default()
        },
    );
    request.exclude_route_keys = vec!["q/outsider".into()];
    let err = select_model_route_with_config(request, &DEFAULT_ROUTING_CONFIG).unwrap_err();
    assert_eq!(err.reason, RouteFailureReason::AllRoutesInadequate);
    assert_eq!(
        err.earliest_reset,
        Some(5000.0),
        "the diagnostic must name the candidate's reset, not the excluded outsider's earlier one"
    );
}

#[test]
fn top_routable_excludes_config_excluded_fable() {
    let fable = fact(FactBuilder {
        provider_id: "anthropic".into(),
        model_id: "claude-fable-5".into(),
        scores: scores(1_911.0, 2_200.0, 60.0),
        ..Default::default()
    });
    let sol = fact(FactBuilder {
        provider_id: "openai".into(),
        model_id: "gpt-5.6-sol".into(),
        scores: scores(1_838.0, 1_900.0, 60.0),
        ..Default::default()
    });
    let facts = vec![fable, sol];
    let available = availability_of(&facts);
    let excluded = admit_routes(
        &facts,
        None,
        ExclusionPolicy::caller_only(&["anthropic/claude-fable-5".into()]),
        None,
        &available,
        &req(70.0, 0.0),
        &DEFAULT_ROUTING_CONFIG,
    );
    assert_eq!(excluded.top_routable.elo, 1_838.0);

    let admitted = admit_routes(
        &facts,
        None,
        ExclusionPolicy::default(),
        None,
        &available,
        &req(70.0, 0.0),
        &DEFAULT_ROUTING_CONFIG,
    );
    assert_eq!(admitted.top_routable.elo, 1_911.0);
}

#[test]
fn iq_endpoints_admit_all_at_zero_and_clear_only_the_top_at_100() {
    let facts = vec![
        fact(FactBuilder {
            provider_id: "p".into(),
            model_id: "top".into(),
            scores: scores(1_838.0, 2_000.0, 60.0),
            ..Default::default()
        }),
        fact(FactBuilder {
            provider_id: "p".into(),
            model_id: "lower".into(),
            scores: scores(1_600.0, 1_900.0, 80.0),
            ..Default::default()
        }),
    ];
    let available = availability_of(&facts);
    let zero = admit_routes(
        &facts,
        None,
        ExclusionPolicy::default(),
        None,
        &available,
        &req(0.0, 0.0),
        &DEFAULT_ROUTING_CONFIG,
    );
    assert_eq!(zero.admitted.len(), 2);
    assert!(zero
        .admitted
        .iter()
        .all(|route| route.adequacy.clears_adequacy_floor()));

    let max = admit_routes(
        &facts,
        None,
        ExclusionPolicy::default(),
        None,
        &available,
        &req(100.0, 0.0),
        &DEFAULT_ROUTING_CONFIG,
    );
    let cleared: Vec<_> = max
        .admitted
        .iter()
        .filter(|route| route.adequacy.clears_adequacy_floor())
        .map(|route| route.route.id().legacy_route_key())
        .collect();
    assert_eq!(cleared, vec!["p/top"]);
}

#[test]
fn unscored_rows_are_rejected_while_scored_rows_are_admitted() {
    let scored = fact(FactBuilder {
        provider_id: "p".into(),
        model_id: "scored".into(),
        scores: scores(60.0, 1700.0, 100.0),
        ..Default::default()
    });

    let mut unscored = fact(FactBuilder {
        provider_id: "p".into(),
        model_id: "unscored".into(),
        scores: scores(99.0, 2000.0, 200.0),
        ..Default::default()
    });
    unscored.score_provenance = ScoreProvenance::Unscored;

    let selected = select_model_route(input(
        vec![scored, unscored],
        req(20.0, 0.0),
        Extra::default(),
    ))
    .expect("scored candidate is routable");
    assert_eq!(selected.model.model_id, "scored");
    assert!(selected
        .rejected
        .iter()
        .any(
            |rejected| rejected.route_id.legacy_route_key() == "p/unscored"
                && rejected.reason == "unscored_awaiting_placement"
        ));
}

#[test]
fn unscored_zero_score_row_is_unroutable_at_zero_demand_with_typed_rejection() {
    let mut unscored = fact(FactBuilder {
        provider_id: "catalog-provider".into(),
        model_id: "awaiting-placement".into(),
        scores: scores(0.0, 0.0, 0.0),
        supports_vision: Some(true),
        ..Default::default()
    });
    unscored.score_provenance = ScoreProvenance::Unscored;

    let outcome = select_model_route(input(
        vec![unscored],
        req(0.0, 0.0),
        Extra {
            required_capabilities: Some(striatum_core::model_router::RequiredCapabilities {
                vision: Some(true),
                min_context: None,
            }),
            ..Extra::default()
        },
    ));
    let refusal = outcome.expect_err(
        "an unscored row must not route even when zero scores clear a zero-demand capability request",
    );
    assert_eq!(refusal.rejected.len(), 1);
    assert_eq!(refusal.rejected[0].reason, "unscored_awaiting_placement");
}

#[test]
fn counters_producer_false_complete_rate_card_selection_bit_identical() {
    // Gated on counters_producer = false:
    // With counters_producer false, use_basket is never true, and selection is bit-identical
    // to today for every route including routes with a complete rate card.
    let mut complete_card_route = fact(FactBuilder {
        provider_id: "complete".into(),
        model_id: "rate-card-model".into(),
        scores: scores(80.0, 1800.0, 100.0),
        cost_per_m_tok_out: Some(10.0),
        ..Default::default()
    });
    complete_card_route.input_rate = Some(2.0);
    complete_card_route.cache_read_rate = Some(0.5);
    complete_card_route.cache_write_rate = Some(1.5);
    complete_card_route.reasoning_rate = Some(10.0);

    let baseline_route = fact(FactBuilder {
        provider_id: "complete".into(),
        model_id: "rate-card-model".into(),
        scores: scores(80.0, 1800.0, 100.0),
        cost_per_m_tok_out: Some(10.0),
        ..Default::default()
    });

    let selected_card = select_model_route(input(
        vec![complete_card_route],
        req(70.0, 0.0),
        Extra::default(),
    ))
    .unwrap();

    let selected_baseline = select_model_route(input(
        vec![baseline_route],
        req(70.0, 0.0),
        Extra::default(),
    ))
    .unwrap();

    assert_eq!(
        selected_card.score.selection_cost.to_bits(),
        selected_baseline.score.selection_cost.to_bits()
    );
    assert_eq!(
        selected_card.model.model_id,
        selected_baseline.model.model_id
    );
}

fn make_complete_priced_fact(provider: &str, model: &str, speed: f64) -> ModelFact {
    let mut f = fact(FactBuilder {
        provider_id: provider.into(),
        model_id: model.into(),
        scores: scores(80.0, 1800.0, speed),
        cost_per_m_tok_out: Some(10.0),
        ..Default::default()
    });
    f.input_rate = Some(2.0);
    f.cache_read_rate = Some(0.5);
    f.cache_write_rate = Some(1.5);
    f.reasoning_rate = Some(8.0);
    f
}

fn select_with_token_profile(
    input: SelectModelRouteInput<'_>,
    tokens: TokenVector,
    config: &RoutingConfig,
) -> striatum_core::SelectedModelRoute {
    let profiles: RouteTaskProfiles = input
        .facts
        .iter()
        .map(|fact| {
            (
                fact.route_id().to_owned_id(),
                TaskProfile {
                    tokens,
                    level: ProfileLevel::OwnCell,
                    task_count: 20,
                    own_task_count: 20,
                    own_weight: 1.0,
                    keeps_tokenizer: true,
                },
            )
        })
        .collect();
    select_model_route_with_profiles(input, config, None, &[], &Default::default(), &profiles)
        .unwrap()
}

fn select_subscription_task(input: SelectModelRouteInput<'_>) -> striatum_core::SelectedModelRoute {
    select_with_token_profile(
        input,
        TokenVector {
            fresh_input: 1000.0,
            output_excluding_reasoning: 1000.0,
            ..Default::default()
        },
        &DEFAULT_ROUTING_CONFIG,
    )
}

#[test]
fn complete_task_profile_prices_each_dimension_and_only_the_unpriced_route_degrades() {
    let tokens = TokenVector {
        fresh_input: 1000.0,
        output_excluding_reasoning: 500.0,
        reasoning: 100.0,
        cached_read: 2000.0,
        cache_write: 50.0,
    };
    let complete = make_complete_priced_fact("p", "complete", 100.0);
    let mut unpriced = complete.clone();
    unpriced.model_id = "unpriced".into();
    unpriced.cache_read_rate = None;
    let selected = select_with_token_profile(
        input(vec![complete, unpriced], req(50.0, 0.0), Extra::default()),
        tokens,
        &term_off(),
    );
    assert_eq!(selected.route_id.legacy_route_key(), "p/complete");
    assert_eq!(selected.score.pricing_mode, PricingMode::Basket);
    let pricing = selected.score.objective.task_pricing.unwrap();
    assert!((pricing.list_cost_usd.unwrap() - 0.008875).abs() < 1e-12);
    assert!((pricing.normalized_cost - 0.1775).abs() < 1e-12);
    assert!(selected
        .explanation
        .iter()
        .any(|line| line == "route p/unpriced: price_unknown (ranked after known prices)"));
}

// Route ordering must be a total order whatever mix of providers, plans and
// prices arrives. When the same-plan rule was applied pairwise inside the
// comparator it was not transitive (two routes on one plan compared as equal
// cost, a third route on another provider compared on its own cost against
// each), so the winner depended on the order candidates arrived in and large
// shortlists could make Rust's sort panic. Every generated shortlist here
// must select without panicking and select the same route in any arrival
// order.
#[test]
fn generated_shortlists_select_one_winner_in_any_arrival_order() {
    struct Rng(u64);
    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0
        }
        fn below(&mut self, n: u64) -> u64 {
            self.next() % n
        }
    }
    let providers = ["p0", "p1", "p2"];
    // Normalized selection costs (the reference is 30 $/Mtok); 0.05 is the
    // effectively-free threshold, so both sides of it appear.
    let costs = [0.03, 0.05, 0.10, 0.20, 0.40, 0.80];
    let elos = [1_300.0, 1_350.0, 1_400.0, 1_450.0, 1_500.0];
    let mut rng = Rng(0xD1B5_4A32_D192_ED03);
    for trial in 0..400 {
        let len = if trial % 20 == 0 {
            40
        } else {
            3 + rng.below(4) as usize
        };
        let covered: HashSet<String> = providers
            .iter()
            .filter(|_| rng.below(2) == 0)
            .map(|p| p.to_string())
            .collect();
        let facts: Vec<ModelFact> = (0..len)
            .map(|i| {
                fact(FactBuilder {
                    provider_id: providers[rng.below(3) as usize].to_string(),
                    model_id: format!("m{i}"),
                    scores: scores(elos[rng.below(5) as usize], 1_500.0, 100.0),
                    cost_per_m_tok_out: Some(costs[rng.below(6) as usize] * 30.0),
                    ..Default::default()
                })
            })
            .collect();
        let mut winner: Option<String> = None;
        for rotation in 0..facts.len().min(8) {
            for reversed in [false, true] {
                let mut arrival = facts.clone();
                arrival.rotate_left(rotation);
                if reversed {
                    arrival.reverse();
                }
                let covered = covered.clone();
                let selected = select_model_route(input(
                    arrival,
                    req(80.0, 0.0),
                    Extra {
                        is_subscription_route: Some(Box::new(move |route: &ModelRoute| {
                            covered.contains(route.id().capacity().provider())
                        })),
                        ..Default::default()
                    },
                ));
                let Ok(selected) = selected else { continue };
                let key = selected.route_id.legacy_route_key();
                match &winner {
                    None => winner = Some(key),
                    Some(first) => assert_eq!(
                        first, &key,
                        "trial {trial}: winner depends on arrival order"
                    ),
                }
            }
        }
    }
}

// ── over-qualification term ─────────────────────────────────────────────────
//
// Prices are effective $/Mtok out (list ÷ subscription subsidy) as the live
// fleet carried them on 2026-10-02: opus 1.11 (cost 0.037), sol 6.1 0.40
// (0.013), flash 0.25 (0.008), luna 0.02 (0.0007). All four sit inside the
// effectively-free bucket, where opus used to win low-demand work on speed.

fn priced(provider: &str, model: &str, elo: f64, eq: f64, speed: f64, price: f64) -> ModelFact {
    fact(FactBuilder {
        provider_id: provider.into(),
        model_id: model.into(),
        scores: scores(elo, eq, speed),
        cost_per_m_tok_out: Some(price),
        ..Default::default()
    })
}

fn opus() -> ModelFact {
    priced(
        "anthropic",
        "claude-opus-5-5",
        1_960.0,
        1_500.0,
        120.0,
        1.11,
    )
}

fn sol() -> ModelFact {
    priced("openai", "gpt-6.1-sol", 1_884.0, 1_300.0, 80.0, 0.40)
}

fn flash() -> ModelFact {
    priced(
        "google",
        "antigravity-gemini-3.8-flash",
        1_710.0,
        1_200.0,
        60.0,
        0.25,
    )
}

/// eq 1060 against opus's 1500 is 37 on the demand scale: just under an eq-40
/// bar (fit 0.97), so luna clears the adequacy floor without fitting exactly.
fn luna() -> ModelFact {
    priced("openai", "gpt-6-luna", 1_641.0, 1_060.0, 55.0, 0.02)
}

fn covered<'a>() -> Extra<'a> {
    Extra {
        is_subscription_route: Some(Box::new(|_: &ModelRoute| true)),
        ..Default::default()
    }
}

fn term_off() -> RoutingConfig {
    RoutingConfig {
        overqualification: OverqualificationConfig {
            base: 0.0,
            ..DEFAULT_OVERQUALIFICATION
        },
        ..DEFAULT_ROUTING_CONFIG
    }
}

#[path = "it/cost_scaled_overqualification.rs"]
mod cost_scaled_overqualification;

fn has_term_line(explanation: &[String]) -> bool {
    explanation
        .iter()
        .any(|line| line.starts_with("overqualified"))
}

#[test]
fn overqualification_at_demand_30_hands_flash_the_work_opus_won_on_speed() {
    let facts = vec![flash(), sol(), opus()];
    let without = select_model_route_with_config(
        input(facts.clone(), req(30.0, 0.0), covered()),
        &term_off(),
    )
    .unwrap();
    assert_eq!(
        without.route_id.legacy_route_key(),
        "anthropic/claude-opus-5-5",
        "fixture must reproduce the incident: opus wins the free bucket on speed"
    );

    let with = select_model_route(input(facts.clone(), req(30.0, 0.0), covered())).unwrap();
    assert_eq!(
        with.route_id.legacy_route_key(),
        "google/antigravity-gemini-3.8-flash"
    );
    assert_eq!(with.score.objective.overqualification, 0.0);
    assert!(!has_term_line(&with.explanation), "{:?}", with.explanation);

    let priced = price_selection_shortlist(
        input(facts, req(30.0, 0.0), covered()),
        &DEFAULT_ROUTING_CONFIG,
    )
    .unwrap();
    let term = |key: &str| {
        priced
            .routes
            .iter()
            .find(|route| route.route_key == key)
            .unwrap()
            .overqualification
    };
    assert!((term("anthropic/claude-opus-5-5") - 0.35).abs() < 1e-9);
    assert!((term("openai/gpt-6.1-sol") - 0.141).abs() < 1e-3);
    assert_eq!(term("google/antigravity-gemini-3.8-flash"), 0.0);
}

#[test]
fn overqualification_leaves_opus_at_demand_70_as_it_was() {
    let facts = vec![flash(), sol(), opus()];
    let without = select_model_route_with_config(
        input(facts.clone(), req(70.0, 0.0), covered()),
        &term_off(),
    )
    .unwrap();
    let with = select_model_route(input(facts, req(70.0, 0.0), covered())).unwrap();
    assert_eq!(
        without.route_id.legacy_route_key(),
        "anthropic/claude-opus-5-5"
    );
    assert_eq!(
        with.route_id.legacy_route_key(),
        without.route_id.legacy_route_key()
    );
    assert_eq!(with.score, without.score);
    assert_eq!(with.explanation, without.explanation);
}

#[test]
fn overqualification_is_soft_opus_alone_at_demand_30_still_wins_and_says_why() {
    let selected = select_model_route(input(vec![opus()], req(30.0, 0.0), covered())).unwrap();
    assert_eq!(
        selected.route_id.legacy_route_key(),
        "anthropic/claude-opus-5-5"
    );
    assert!((selected.score.objective.overqualification - 0.35).abs() < 1e-9);
    assert!(
        (selected.score.selection_cost - (1.11 / 30.0 + 0.35)).abs() < 1e-9,
        "the term is added to the selection cost"
    );
    assert!(
        selected
            .explanation
            .iter()
            .any(|line| line == "overqualified +0.35 (surplus 70 over 30)"),
        "{:?}",
        selected.explanation
    );
    let json = serde_json::to_value(&selected.score).unwrap();
    assert!((json["objective"]["overqualification"].as_f64().unwrap() - 0.35).abs() < 1e-9);
}

#[test]
fn overqualification_has_no_term_when_iq_demand_is_zero() {
    let facts = vec![flash(), sol(), opus()];
    let priced = price_selection_shortlist(
        input(facts.clone(), req(0.0, 30.0), covered()),
        &DEFAULT_ROUTING_CONFIG,
    )
    .unwrap();
    assert!(!priced.routes.is_empty());
    assert!(priced
        .routes
        .iter()
        .all(|route| route.overqualification == 0.0));
    let without = select_model_route_with_config(
        input(facts.clone(), req(0.0, 30.0), covered()),
        &term_off(),
    )
    .unwrap();
    let with = select_model_route(input(facts, req(0.0, 30.0), covered())).unwrap();
    assert_eq!(
        with.route_id.legacy_route_key(),
        without.route_id.legacy_route_key()
    );
    assert!(!has_term_line(&with.explanation));
}

#[test]
fn overqualification_guard_keeps_opus_when_the_term_would_pick_a_route_short_on_eq() {
    // The recorded iq 55 / eq 40 mason: opus fits exactly, luna is 37 on eq.
    let facts = vec![opus(), luna()];
    let without = select_model_route_with_config(
        input(facts.clone(), req(55.0, 40.0), covered()),
        &term_off(),
    )
    .unwrap();
    assert_eq!(
        without.route_id.legacy_route_key(),
        "anthropic/claude-opus-5-5"
    );

    let priced = price_selection_shortlist(
        input(facts.clone(), req(55.0, 40.0), covered()),
        &DEFAULT_ROUTING_CONFIG,
    )
    .unwrap();
    let opus_entry = priced
        .routes
        .iter()
        .find(|route| route.route_key == "anthropic/claude-opus-5-5")
        .unwrap();
    assert!(
        opus_entry.selection_cost > 0.05,
        "the term lifts opus out of the free bucket ({})",
        opus_entry.selection_cost
    );

    let with = select_model_route(input(facts, req(55.0, 40.0), covered())).unwrap();
    assert_eq!(
        with.route_id.legacy_route_key(),
        "anthropic/claude-opus-5-5"
    );
    assert!(
        with.explanation.iter().any(|line| line
            == "overqualification guard: kept anthropic/claude-opus-5-5 (adequacy 1.00); the term would have picked openai/gpt-6-luna, which fits the demand less well (adequacy 0.99)"),
        "{:?}",
        with.explanation
    );
}

#[test]
fn overqualification_guard_lets_the_term_move_work_to_a_route_that_fits_as_well() {
    // Same request; sol 6.1 fits eq 40 exactly and sits 34 over iq 55 (no term).
    let facts = vec![opus(), luna(), sol()];
    let without = select_model_route_with_config(
        input(facts.clone(), req(55.0, 40.0), covered()),
        &term_off(),
    )
    .unwrap();
    assert_eq!(
        without.route_id.legacy_route_key(),
        "anthropic/claude-opus-5-5"
    );
    let with = select_model_route(input(facts, req(55.0, 40.0), covered())).unwrap();
    assert_eq!(with.route_id.legacy_route_key(), "openai/gpt-6.1-sol");
    assert!(!with
        .explanation
        .iter()
        .any(|line| line.starts_with("overqualification guard")));
}

// ── caller concurrency slots ────────────────────────────────────────────────

mod slot_saturation {
    use super::*;
    use striatum_core::model_router::select_model_route_with_slots;
    use striatum_core::{ConcurrencySlotState, ConcurrencySlots};

    /// The cheapest adequate route, so it wins whenever its slot has room.
    fn opus() -> ModelFact {
        fact(FactBuilder {
            provider_id: "anthropic".into(),
            model_id: "opus".into(),
            scores: scores(62.0, 1900.0, 60.0),
            cost_per_m_tok_out: Some(2.0),
            ..Default::default()
        })
    }

    /// Adequate but pricier: the runner-up.
    fn sol() -> ModelFact {
        fact(FactBuilder {
            provider_id: "openai".into(),
            model_id: "sol".into(),
            scores: scores(62.0, 1900.0, 60.0),
            cost_per_m_tok_out: Some(10.0),
            ..Default::default()
        })
    }

    /// Cheapest of all and never full, but below the requirement bar: a full
    /// provider must never push the decision onto it.
    fn weak() -> ModelFact {
        fact(FactBuilder {
            provider_id: "cheapco".into(),
            model_id: "weak".into(),
            scores: scores(34.0, 1450.0, 300.0),
            cost_per_m_tok_out: Some(0.1),
            ..Default::default()
        })
    }

    fn slot(key: &str, running: u32, limit: u32) -> ConcurrencySlotState {
        ConcurrencySlotState {
            key: key.to_string(),
            running,
            limit,
            queued: 0,
        }
    }

    fn select(slots: Option<&ConcurrencySlots>) -> striatum_core::SelectedModelRoute {
        select_model_route_with_slots(
            input(
                vec![weak(), opus(), sol()],
                req(80.0, 20.0),
                Extra::default(),
            ),
            &DEFAULT_ROUTING_CONFIG,
            slots,
        )
        .unwrap()
    }

    #[test]
    fn a_saturated_preferred_provider_yields_to_the_next_adequate_candidate() {
        let slots = ConcurrencySlots::new([slot("anthropic/opus", 50, 40)]);
        let selected = select(Some(&slots));

        assert_eq!(selected.route_id.legacy_route_key(), "openai/sol");
        let skip = selected
            .rejected
            .iter()
            .find(|rejected| rejected.route_id.legacy_route_key() == "anthropic/opus")
            .expect("the skipped route is in the rejected list");
        assert_eq!(skip.reason, "provider_saturated");
        assert_eq!(skip.detail.as_deref(), Some("anthropic/opus 50/40"));
        assert!(
            selected.explanation.iter().any(|line| line
                == "route anthropic/opus skipped: provider_saturated: anthropic/opus 50/40"),
            "explanation names the skip: {:?}",
            selected.explanation
        );
        let saturation = selected.slot_saturation.expect("the skip is reported");
        assert_eq!(saturation.skipped.len(), 1);
        assert_eq!(saturation.queued_on, None);
    }

    #[test]
    fn every_adequate_provider_saturated_keeps_the_normal_winner_and_says_it_queues() {
        let slots =
            ConcurrencySlots::new([slot("anthropic/opus", 50, 40), slot("openai/sol", 25, 25)]);
        let selected = select(Some(&slots));

        assert_eq!(
            selected.route_id.legacy_route_key(),
            "anthropic/opus",
            "the normal winner is kept; the inadequate route with room is never chosen"
        );
        assert!(
            selected
                .explanation
                .iter()
                .any(|line| line
                    == "all adequate providers saturated; queued on anthropic/opus (50/40)"),
            "explanation says the winner will queue: {:?}",
            selected.explanation
        );
        assert!(selected
            .rejected
            .iter()
            .all(|rejected| rejected.reason != "provider_saturated"));
        let saturation = selected.slot_saturation.expect("the queue is reported");
        assert!(saturation.skipped.is_empty());
        assert_eq!(saturation.queued_on, Some(slot("anthropic/opus", 50, 40)));
    }

    #[test]
    fn no_slot_state_or_slots_with_room_leave_the_decision_unchanged() {
        let baseline = select_model_route_with_config(
            input(
                vec![weak(), opus(), sol()],
                req(80.0, 20.0),
                Extra::default(),
            ),
            &DEFAULT_ROUTING_CONFIG,
        )
        .unwrap();
        assert_eq!(baseline.route_id.legacy_route_key(), "anthropic/opus");
        assert_eq!(baseline.slot_saturation, None);

        assert_eq!(select(None), baseline);
        let roomy =
            ConcurrencySlots::new([slot("anthropic/opus", 39, 40), slot("openai/sol", 50, 0)]);
        assert_eq!(select(Some(&roomy)), baseline);
    }
}

fn quota_account(used: f64) -> striatum_core::subscription::QuotaAccount {
    striatum_core::subscription::QuotaAccount {
        weekly_used: used,
        weekly_remaining_fraction: 0.5,
        hours_to_reset: 84.0,
        short_walled: false,
        short_windows: Vec::new(),
        banked_resets: 3,
        banked_expires_at_ms: Some(2_000_000),
        banked_credit_expiries_ms: Vec::new(),
        banked_kind_expiries_ms: Vec::new(),
        scoped_windows: Vec::new(),
        prepaid_credits: false,
    }
}

fn subscription_plan(
    tier: &str,
    fee: f64,
    used: &[f64],
) -> striatum_core::subscription::SubscriptionPlan {
    striatum_core::subscription::SubscriptionPlan {
        tier: Some(tier.into()),
        plan: None,
        measured: None,
        fee_usd: fee,
        accounts: used
            .iter()
            .map(|u| {
                let mut account = quota_account(*u);
                if tier.starts_with("max_") {
                    account.banked_resets = 0;
                }
                account
            })
            .collect(),
    }
}

fn subscription_scenario(
    claude_use: &[f64],
    margin: f64,
    agent: &str,
) -> SelectModelRouteInput<'static> {
    use striatum_core::subscription::{MeasuredValue, PlanMeasurements, SubscriptionPool};
    let mut facts = vec![
        fact(FactBuilder {
            provider_id: "anthropic".into(),
            model_id: "claude-opus".into(),
            scores: scores(1700.0, 1700.0, 80.0),
            cost_per_m_tok_out: Some(25.0),
            ..Default::default()
        }),
        fact(FactBuilder {
            provider_id: "openai".into(),
            model_id: "gpt-6.1-sol".into(),
            scores: scores(1705.0, 1700.0, 100.0),
            cost_per_m_tok_out: Some(20.0),
            ..Default::default()
        }),
    ];
    for f in &mut facts {
        f.input_rate = Some(if f.provider_id == "anthropic" {
            5.0
        } else {
            4.0
        });
    }
    let mut snapshot = ModelRouteStateSnapshot {
        now: 1_000_000.0,
        ..Default::default()
    };
    for f in &facts {
        let claude = f.provider_id == "anthropic";
        let mut plans = if claude {
            vec![subscription_plan("max_20x", 200.0, claude_use)]
        } else {
            vec![
                subscription_plan("pro_200", 200.0, &[73.0, 89.0]),
                subscription_plan("pro_100", 100.0, &[100.0]),
            ]
        };
        for plan in &mut plans {
            plan.measured = Some(PlanMeasurements::from_latest(MeasuredValue {
                multiplier: if claude { 38.1 } else { 18.7 },
                interval_end_ms: 999_999,
                row_date: "2026-10-09".into(),
            }));
        }
        snapshot.by_capacity.insert(
            f.route_id().capacity().to_owned_id(),
            RouteRuntimeState {
                subscription_pool: Some(std::sync::Arc::new(SubscriptionPool {
                    provider: f.provider_id.clone(),
                    keep_free_percent: if claude { margin } else { 0.0 },
                    plans,
                    now_ms: 1_000_000,
                    ..Default::default()
                })),
                ..Default::default()
            },
        );
    }
    let mut input = input(
        facts,
        req(70.0, 0.0),
        Extra {
            runtime_snapshot: Some(snapshot),
            is_subscription_route: Some(Box::new(|_| true)),
            ..Default::default()
        },
    );
    input.target_agent = agent.into();
    // Operator config lists the heads; this scenario's only head is `alfonso`.
    input.target_is_head = agent == "alfonso";
    input
}

#[test]
fn subscription_margin_blocks_workers_but_not_heads() {
    let worker = select_model_route(subscription_scenario(&[81.0], 20.0, "mason")).unwrap();
    assert_eq!(worker.route_id.legacy_route_key(), "openai/gpt-6.1-sol");
    assert!(worker
        .rejected
        .iter()
        .any(|r| r.route_id.legacy_route_key() == "anthropic/claude-opus"
            && r.reason == "subscription_reserve"));
    let rejection = worker
        .rejected
        .iter()
        .find(|r| r.reason == "subscription_reserve")
        .unwrap();
    let diagnostic: serde_json::Value =
        serde_json::from_str(rejection.detail.as_deref().unwrap()).unwrap();
    assert_eq!(diagnostic["pool"], "anthropic");
    assert_eq!(diagnostic["unit"], "weekly_percentage_points_per_account");
    assert_eq!(diagnostic["plans"][0]["headroomPoints"], 19.0);
    assert_eq!(diagnostic["plans"][0]["keepFreePoints"], 19.0);
    assert_eq!(diagnostic["plans"][0]["availablePoints"], 0.0);
    assert!(diagnostic["rule"]
        .as_str()
        .unwrap()
        .contains("keep-free margin"));
    let head = select_model_route(subscription_scenario(&[81.0], 20.0, "alfonso")).unwrap();
    assert!(!head
        .rejected
        .iter()
        .any(|r| r.route_id.legacy_route_key() == "anthropic/claude-opus"));
    let unknown_worker =
        select_model_route(subscription_scenario(&[81.0], 20.0, "hire_research")).unwrap();
    assert!(unknown_worker
        .rejected
        .iter()
        .any(|r| r.reason == "subscription_reserve"));
}

fn all_reserved_subscription_scenario() -> SelectModelRouteInput<'static> {
    let mut input = subscription_scenario(&[81.0], 20.0, "mason");
    for runtime in input
        .runtime_snapshot
        .as_mut()
        .unwrap()
        .by_capacity
        .values_mut()
    {
        std::sync::Arc::make_mut(runtime.subscription_pool.as_mut().unwrap()).keep_free_percent =
            100.0;
    }
    input
}

/// The two best models of the scenario.
fn subscription_panel(
    input: SelectModelRouteInput<'static>,
    floor: Option<u8>,
    package_tokens: Option<usize>,
) -> SelectedPanel {
    let input = SelectPanelInput {
        panel_spec: PanelSpec {
            class: PanelClass::Audit,
            temperature_spread: None,
        },
        facts: input.facts,
        runtime_snapshot: input.runtime_snapshot,
        available_models: input.available_models,
        availability_substrate: AvailabilitySubstrate::Host,
        availability_label: "host".to_string(),
        exclude_route_keys: input.exclude_route_keys,
        computed_operator_exclusions: input.computed_operator_exclusions,
        operator_exclude_keys: input.operator_exclude_keys,
        required_capabilities: input.required_capabilities,
        is_subscription_route: input.is_subscription_route,
        package_tokens,
    };
    select_panel_with_availability(
        input,
        &DEFAULT_ROUTING_CONFIG,
        &ClassPanelPolicy {
            top_k: 2,
            by: PanelOrder::Iq,
            extra: 0,
            extra_by: None,
            floor,
        },
        &PanelSelectionContext::default(),
        &Default::default(),
    )
    .unwrap()
}

#[test]
fn all_reserved_panel_reports_each_reserve_before_iq_package_and_diversity() {
    let partial = subscription_panel(subscription_scenario(&[81.0], 20.0, "mason"), None, None);
    assert_eq!(partial.members.len(), 1);
    let partial_cause = &partial.shortfall.unwrap().causes[0];

    for floor in [None, Some(80)] {
        for package_tokens in [None, Some(usize::MAX)] {
            let panel =
                subscription_panel(all_reserved_subscription_scenario(), floor, package_tokens);
            assert!(panel.members.is_empty());
            assert!(panel.runner_up.is_empty());
            let shortfall = panel.shortfall.expect("every requested seat is reserved");
            assert_eq!(shortfall.code, PanelShortfallCode::SizeReduced);
            assert_eq!(
                shortfall.detail,
                "only 0 of 2 requested panel slots can be served"
            );
            assert_eq!(shortfall.causes.len(), 2);
            assert_eq!(&shortfall.causes[0], partial_cause);
            for (cause, model) in shortfall
                .causes
                .iter()
                .zip(["anthropic/claude-opus", "openai/gpt-6.1-sol"])
            {
                assert_eq!(cause.subject.legacy_model(), model);
                assert_eq!(cause.reason, PanelCauseReason::QuotaExhausted);
                assert_eq!(
                    cause.detail.as_deref(),
                    Some("no live account has weekly quota above its keep-free margin")
                );
            }
        }
    }
}

#[test]
fn all_reserved_single_selection_returns_a_typed_refusal() {
    let refusal = select_model_route(all_reserved_subscription_scenario()).unwrap_err();
    assert_eq!(refusal.reason, RouteFailureReason::NoAvailableModel);
    assert_eq!(refusal.rejected.len(), 2);
    assert!(refusal
        .rejected
        .iter()
        .all(|rejection| rejection.reason == "subscription_reserve"));
}

#[test]
fn subscription_today_iq70_claude_wins_then_reserve_pressure_flips_to_sol() {
    let selected = select_subscription_task(subscription_scenario(
        &[3.0, 3.0, 51.0, 53.0, 100.0],
        20.0,
        "mason",
    ));
    assert_eq!(
        selected.route_id.legacy_route_key(),
        "anthropic/claude-opus"
    );
    let pricing = selected.score.objective.subscription_pricing.unwrap();
    assert_eq!(pricing.available_points, Some(210.0));
    assert_eq!(pricing.banked_resets_applied, 0);
    assert_eq!(pricing.value_multiplier, 38.1);
    assert!((pricing.list_cost_usd - 0.03).abs() < 1e-12);
    assert!((pricing.dollars() - 0.002_232).abs() < 0.000_000_5);
    assert_eq!(pricing.keep_free_percent, 20.0);
    assert!(selected
        .explanation
        .iter()
        .any(|line| line.contains("astrocyte 2026-10-09")));
    let selected = select_subscription_task(subscription_scenario(
        &[78.0, 78.0, 78.0, 78.0, 100.0],
        20.0,
        "mason",
    ));
    assert_eq!(selected.route_id.legacy_route_key(), "openai/gpt-6.1-sol");
    assert_eq!(
        selected
            .score
            .objective
            .subscription_pricing
            .unwrap()
            .banked_resets_applied,
        0
    );
}

#[test]
fn subscription_pressure_is_monotone_and_expiring_headroom_is_cheaper() {
    use striatum_core::subscription::plan_pressure;
    assert!(plan_pressure(0.5, 0.01) > 90.0 * plan_pressure(0.5, 0.1));
    assert!(plan_pressure(0.01, 0.5) < plan_pressure(0.5, 0.5));
}

#[test]
fn subscription_fresh_astro_overrides_operator_for_workers_and_heads() {
    for agent in ["mason", "alfonso"] {
        let mut input = subscription_scenario(&[3.0], 20.0, agent);
        input.facts[0].subscription_multiplier = Some(18.0);
        let selected = select_model_route(input).unwrap();
        let pricing = selected.score.objective.subscription_pricing.unwrap();
        assert_eq!(pricing.value_source, "astrocyte 2026-10-09");
        assert_eq!(pricing.value_multiplier, 38.1);
        assert!(selected
            .explanation
            .iter()
            .any(|line| line.contains("astrocyte 2026-10-09")));
    }
}

#[test]
fn subscription_stale_or_absent_measurement_uses_operator_then_one() {
    use striatum_core::subscription::ASTRO_MAX_AGE_MS;
    for stale in [false, true] {
        for operator in [None, Some(18.7)] {
            let mut input = subscription_scenario(&[], 0.0, "mason");
            input.facts.truncate(1);
            input.facts[0].subscription_multiplier = operator;
            let snapshot = input.runtime_snapshot.as_mut().unwrap();
            let runtime = snapshot
                .by_capacity
                .get_mut(&striatum_core::CapacityId::from_parts(
                    "anthropic".to_owned(),
                    "claude-opus".to_owned(),
                ))
                .unwrap();
            let pool = std::sync::Arc::make_mut(runtime.subscription_pool.as_mut().unwrap());
            if stale {
                let measured = pool.plans[0].measured.as_mut().unwrap();
                measured.latest.as_mut().unwrap().interval_end_ms = pool.now_ms - ASTRO_MAX_AGE_MS;
            } else {
                pool.plans[0].measured = None;
            }
            let selected = select_model_route(input).unwrap();
            let pricing = selected.score.objective.subscription_pricing.unwrap();
            assert_eq!(pricing.plan_pressure, 1.0);
            assert_eq!(pricing.value_multiplier, operator.unwrap_or(1.0));
            assert_eq!(
                pricing.value_source,
                if operator.is_some() {
                    "operator override"
                } else {
                    "unmeasured"
                }
            );
        }
    }
}

#[test]
fn subscription_task_cost_examples_and_api_list_cost() {
    use striatum_core::billing::{BillingPlane, BillingRate};
    use striatum_core::routing_config::COST_REFERENCE_PER_MTOK;
    use striatum_core::subscription::{MeasuredValue, PlanMeasurements, SubscriptionPool};
    for (provider, model, list, multiplier, expected) in [
        (
            "openai",
            "gpt-6.1-sol",
            0.84,
            Some(18.7),
            0.044_919_786_096_256_68,
        ),
        (
            "meta",
            "muse-spark-1.3-contributor",
            0.063,
            Some(6.0),
            0.0105,
        ),
        ("api", "metered", 1.0, None, 1.0),
    ] {
        for head in [false, true] {
            let mut input = subscription_scenario(&[], 0.0, "mason");
            input.target_is_head = head;
            input.facts.truncate(1);
            let fact = &mut input.facts[0];
            fact.provider_id = provider.into();
            fact.model_id = model.into();
            fact.input_rate = Some(0.0);
            fact.cost_per_m_tok_out = Some(list * 1000.0);
            if multiplier.is_none() {
                fact.cost_per_m_tok_out = Some(1.0);
                fact.billing_plane = Some(BillingPlane {
                    provider_id: provider.into(),
                    auth_method: "apikey".into(),
                    kind: "upstream".into(),
                    selection_reason: "fixture API credential".into(),
                    rates: [("rate.output".into(), BillingRate::Priced { rate: 1.0 })].into(),
                });
            }
            input.available_models =
                striatum_core::RouteSet::from_capacities([striatum_core::CapacityId::from_parts(
                    provider, model,
                )
                .to_owned_id()]);
            input.is_subscription_route = Some(Box::new(move |_| multiplier.is_some()));
            let snapshot = input.runtime_snapshot.as_mut().unwrap();
            snapshot.by_capacity.clear();
            snapshot.by_capacity.insert(
                striatum_core::CapacityId::from_parts(provider, model).to_owned_id(),
                RouteRuntimeState {
                    subscription_pool: Some(std::sync::Arc::new(SubscriptionPool {
                        provider: provider.into(),
                        plans: vec![{
                            let mut plan = subscription_plan("plan", 200.0, &[]);
                            plan.measured = Some(PlanMeasurements::from_latest(MeasuredValue {
                                multiplier: multiplier.unwrap_or(99.0),
                                interval_end_ms: 999_999,
                                row_date: "2026-10-09".into(),
                            }));
                            plan
                        }],
                        now_ms: 1_000_000,
                        ..Default::default()
                    })),
                    ..Default::default()
                },
            );
            let selected = if multiplier.is_some() {
                select_subscription_task(input)
            } else {
                select_model_route(input).unwrap()
            };
            if let Some(multiplier) = multiplier {
                let price = selected
                    .score
                    .objective
                    .subscription_pricing
                    .as_ref()
                    .unwrap();
                assert_eq!(price.value_multiplier, multiplier);
                assert_eq!(price.plan_pressure, 1.0);
                assert!((price.list_cost_usd - list).abs() < 1e-12);
                assert!((price.dollars() - expected).abs() < 1e-12);
            } else {
                assert!(selected.score.objective.subscription_pricing.is_none());
                assert!(
                    (selected.score.objective.cost * COST_REFERENCE_PER_MTOK - expected).abs()
                        < 1e-12
                );
            }
        }
    }
}

#[test]
fn unpriced_subscription_cannot_win_basket_or_plan_value_pricing() {
    for measured in [false, true] {
        let mut input = subscription_scenario(&[3.0], 0.0, "explore");
        input.requirements = req(30.0, 0.0);
        input.facts[0].scores.elo = 1884.0;
        input.facts[0].scores.speed = 1000.0;
        input.facts[0].cost_per_m_tok_out = None;
        input.facts[0].cost_tier = None;
        if !measured {
            for state in input
                .runtime_snapshot
                .as_mut()
                .unwrap()
                .by_capacity
                .values_mut()
            {
                for plan in
                    &mut std::sync::Arc::make_mut(state.subscription_pool.as_mut().unwrap()).plans
                {
                    plan.measured = None;
                }
            }
        }
        let selected = select_subscription_task(input);
        assert_eq!(selected.model.provider_id, "openai", "measured={measured}");
        assert!(selected.explanation.join("\n").contains("price_unknown"));
    }
}

#[test]
fn subscription_close_economic_prices_preserve_quality_tiebreak() {
    let mut input = subscription_scenario(&[3.0], 0.0, "mason");
    input.requirements = req(100.0, 0.0);
    let runtime = input
        .runtime_snapshot
        .as_mut()
        .unwrap()
        .by_capacity
        .get_mut(&striatum_core::CapacityId::from_parts(
            "openai".to_owned(),
            "gpt-6.1-sol".to_owned(),
        ))
        .unwrap();
    let pool = std::sync::Arc::make_mut(runtime.subscription_pool.as_mut().unwrap());
    let mut measured = pool.plans[0].measured.clone().unwrap();
    measured.latest.as_mut().unwrap().multiplier = 30.2;
    pool.plans = vec![subscription_plan("pro_200", 200.0, &[3.0])];
    pool.plans[0].measured = Some(measured);
    let selected = select_subscription_task(input);
    assert_eq!(selected.route_id.legacy_route_key(), "openai/gpt-6.1-sol");
}

#[test]
fn no_route_refusal_groups_fences_and_attributes_xai_wall() {
    let mut input = subscription_scenario(&[81.0], 20.0, "mason");
    let now = 1_791_694_675_127.0;
    let until = 1_792_081_969_000.0;
    input.facts[1].provider_id = "xai".into();
    input.facts[1].model_id = "grok-4.7".into();
    let snapshot = input.runtime_snapshot.as_mut().unwrap();
    snapshot.now = now;
    let runtime = snapshot
        .by_capacity
        .get_mut(&striatum_core::CapacityId::from_parts(
            "anthropic".to_owned(),
            "claude-opus".to_owned(),
        ))
        .unwrap();
    let pool = std::sync::Arc::make_mut(runtime.subscription_pool.as_mut().unwrap());
    for plan in &mut pool.plans {
        for account in &mut plan.accounts {
            account.hours_to_reset = 133.0346825;
        }
    }
    snapshot.by_route.insert(
        striatum_core::RouteId::from_parts("xai", "grok-4.7", None).to_owned_id(),
        RouteRuntimeState {
            quota_exhausted_until: Some(until),
            ..Default::default()
        },
    );
    input.facts.push(fact(FactBuilder {
        provider_id: "openai".into(),
        model_id: "gpt".into(),
        ..Default::default()
    }));
    input.exclude_route_keys = vec!["openai".into()];
    for i in 0..10 {
        let model = format!("operator-{i}");
        input.facts.push(fact(FactBuilder {
            provider_id: "google".into(),
            model_id: model.clone(),
            ..Default::default()
        }));
        input.operator_exclude_keys.push(format!("google/{model}"));
    }
    input.available_models = input.facts.iter().map(ModelFact::route_id).collect();
    input.is_subscription_route = Some(Box::new(|route| {
        route.id().capacity().provider() == "anthropic"
    }));
    let error = select_model_route(input).unwrap_err();
    assert_eq!(error.reason, RouteFailureReason::QuotaOrCooldownExhausted);
    assert_eq!(error.earliest_reset, Some(until));
    assert_eq!(
        error
            .earliest_reset_route
            .as_ref()
            .map(striatum_core::RouteId::legacy_route_key)
            .as_deref(),
        Some("xai/grok-4.7")
    );
    let message = error.refusal_message();
    for expected in [
        "excluded by operator: 10",
        "below keep-free margin: 1 (anthropic)",
        "out of credit: 1 (xai/grok-4.7, until_ms=1792081969000)",
        "excluded for this item/caller: 1 (openai)",
        "Earliest route wall expiry: xai/grok-4.7 (until_ms=1792081969000)",
    ] {
        assert!(message.contains(expected), "missing {expected}: {message}");
    }
    let groups = serde_json::to_value(error.blocking_causes()).unwrap();
    assert!(groups
        .as_array()
        .unwrap()
        .iter()
        .any(|group| group["reason"] == "excluded_by_operator" && group["count"] == 10));
}

#[path = "model_router/blocking_causes.rs"]
mod blocking_causes;
#[path = "model_router/candidate_scores.rs"]
mod candidate_scores;

/// A plan whose serving credential Fusiform publishes no rates for (`no_coverage`)
/// has no price unless the operator configured a subscription multiplier for its
/// provider, in which case the catalog base rates price it. The decision says
/// which of the two happened, naming the provider in the first case.
#[test]
fn uncovered_plan_names_the_missing_multiplier_or_prices_at_list() {
    use striatum_core::billing::{BillingPlane, BillingRate};

    fn uncovered_plan(multiplier: Option<f64>, uncovered: bool) -> ModelFact {
        let mut plan = make_complete_priced_fact("giraffe", "stripes-1", 90.0);
        plan.subscription_multiplier = multiplier;
        let rates = if uncovered {
            [
                "rate.input",
                "rate.output",
                "rate.cache_read",
                "rate.cache_write",
            ]
            .into_iter()
            .map(|key| (key.to_string(), BillingRate::Unpriced))
            .collect()
        } else {
            [
                ("rate.input".to_string(), BillingRate::Priced { rate: 2.0 }),
                ("rate.output".to_string(), BillingRate::Priced { rate: 6.0 }),
                (
                    "rate.cache_read".to_string(),
                    BillingRate::Priced { rate: 0.5 },
                ),
            ]
            .into_iter()
            .collect()
        };
        // The fact columns carry the same base rates a live attachment copies
        // from the catalog, so the basket fallbacks (reasoning to output,
        // cache-write to input) read what the plane does.
        plan.cost_per_m_tok_out = Some(6.0);
        plan.input_rate = Some(2.0);
        plan.cache_read_rate = Some(0.5);
        plan.cache_write_rate = Some(1.5);
        plan.reasoning_rate = Some(6.0);
        plan.billing_plane = Some(BillingPlane {
            provider_id: "giraffe".into(),
            auth_method: "oauth".into(),
            kind: "no_coverage fallback".into(),
            selection_reason: "single listed method".into(),
            rates,
        });
        plan
    }

    let tokens = TokenVector {
        fresh_input: 10_000.0,
        output_excluding_reasoning: 2_000.0,
        cached_read: 5_000.0,
        ..Default::default()
    };
    let select = |fact| {
        select_with_token_profile(
            input(
                vec![fact],
                req(20.0, 0.0),
                Extra {
                    is_subscription_route: Some(Box::new(|_| true)),
                    ..Default::default()
                },
            ),
            tokens,
            &term_off(),
        )
    };
    let selected = select(uncovered_plan(None, true));
    assert!(selected.score.objective.price_unknown);
    let explanation = selected.explanation.join("\n");
    assert!(
        explanation
            .contains("price_unknown: giraffe has no plan pricing and no subscription multiplier"),
        "{explanation}"
    );

    // The same route with a configured multiplier prices at list divided by it.
    let list_dollars = (10_000.0 * 2.0 + 2_000.0 * 6.0 + 5_000.0 * 0.5) / 1_000_000.0;
    let expected =
        list_dollars / striatum_core::routing_config::BASKET_REFERENCE_COST_PER_MESSAGE / 15.0;
    let selected = select(uncovered_plan(Some(15.0), false));
    let price = selected.score.objective.task_pricing.as_ref().unwrap();
    assert!(price.unpriced_dimensions.is_empty());
    assert!((price.normalized_cost - expected).abs() < 1e-12);
    let explanation = selected.explanation.join("\n");
    assert!(!selected.score.objective.price_unknown, "{explanation}");
    assert!(
        !explanation.contains("no plan pricing and no subscription multiplier"),
        "{explanation}"
    );

    // A configured multiplier alone does not invent rates the catalog does not
    // serve: the route stays unknown, but the note names the multiplier rather
    // than the missing plan pricing.
    let mut without_rates = uncovered_plan(Some(15.0), true);
    without_rates.cost_per_m_tok_out = None;
    let selected = select(without_rates);
    let explanation = selected.explanation.join("\n");
    assert!(selected.score.objective.price_unknown, "{explanation}");
}
