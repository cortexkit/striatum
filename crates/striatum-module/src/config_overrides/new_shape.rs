use super::*;
use crate::config_policy::{
    consumer_matches, is_slot, resolve_consumer_policy, slot_consumer, ConsumerPolicy, EntityPolicy,
};

#[derive(Clone, Copy)]
enum PinOnlyScope {
    ProviderAndModel,
    Model,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RuleSource<'a> {
    Provider(&'a str, &'static str),
    Model(&'a str, &'static str),
    BuiltIn(RouteCost),
}

impl RuleSource<'_> {
    fn setting(self) -> String {
        use super::settings_shape::pointer;
        match self {
            Self::Provider(key, field) => pointer(&pointer("/providers", key), field),
            Self::Model(key, field) => pointer(&pointer("/models", key), field),
            Self::BuiltIn(_) => "built_in".into(),
        }
    }
}

impl std::fmt::Display for RuleSource<'_> {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Provider(key, field) => write!(out, "providers.{key}.{field}"),
            Self::Model(key, field) => write!(out, "models[{key:?}].{field}"),
            Self::BuiltIn(RouteCost::Free) => out.write_str("built-in free-model pin_only"),
            Self::BuiltIn(_) => out.write_str("built-in metered pin_only"),
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
struct EntityRefusal<'a> {
    detail: String,
    // Whether the refusal references a dot-qualified consumer pattern rather
    // than a top-level consumer name.
    dotted: bool,
    source: RuleSource<'a>,
}

impl<'a> EntityRefusal<'a> {
    fn new(source: RuleSource<'a>, detail: String, dotted: bool) -> Self {
        Self {
            detail,
            dotted,
            source,
        }
    }
}

/// Whether a route may only be named, resolved from the broadest level that has
/// settings for it to the most specific. `automatic_for` lifts a pin-only rule
/// set at its own level or a broader one. A more specific `pin_only: true` is
/// an answer to the broader list, so that list cannot lift it.
#[derive(Default)]
struct PinOnlyRule<'a, 'rules> {
    // Each value is kept with the level that set it, counted from the provider.
    pin_only: Option<(usize, RuleSource<'a>, bool)>,
    automatic_for: Option<(usize, &'rules [String])>,
}

impl<'a, 'rules> PinOnlyRule<'a, 'rules> {
    fn apply(&mut self, level: usize, source: RuleSource<'a>, rules: &'rules EntityPolicy) {
        if let Some(value) = rules.pin_only {
            self.pin_only = Some((level, source, value));
        }
        if let Some(names) = &rules.automatic_for {
            self.automatic_for = Some((level, names));
        }
    }

    /// Routes that cost money per use, or nothing at all, need naming unless
    /// the settings decide otherwise. This rule is broader than every setting,
    /// so any `automatic_for` lifts it.
    fn apply_built_in(&mut self, cost: RouteCost) {
        self.pin_only
            .get_or_insert((0, RuleSource::BuiltIn(cost), true));
    }

    /// The rule that keeps `consumer` from choosing the route automatically.
    /// Without a consumer no list can apply, so the route stays pin-only.
    fn binding(&self, consumer: Option<&str>) -> Option<RuleSource<'a>> {
        let (level, source, true) = self.pin_only? else {
            return None;
        };
        let lifted = self
            .automatic_for
            .filter(|(automatic_level, _)| *automatic_level >= level)
            .zip(consumer)
            .is_some_and(|((_, names), consumer)| {
                names.iter().any(|name| consumer_matches(name, consumer))
            });
        (!lifted).then_some(source)
    }
}

/// Exact slash-delimited model prefixes, owned by one validated settings snapshot.
#[derive(Debug)]
pub(super) struct EntityPolicyIndex(BTreeMap<String, EntityPolicy>);

impl EntityPolicyIndex {
    pub(super) fn compile(config: &RoutingConfigFile) -> Self {
        Self(
            config
                .model_routing
                .models
                .iter()
                .map(|(key, model)| (key.clone(), model.rules.clone()))
                .collect(),
        )
    }

    fn matching<'a, 'r>(
        &'a self,
        route: &'r str,
    ) -> impl Iterator<Item = (&'r str, &'a EntityPolicy)> {
        // Every matching key is either the whole route or ends at a slash.
        // Visit shortest first so each explicitly set field replaces its parent.
        route
            .match_indices('/')
            .map(|(end, _)| &route[..end])
            .chain(std::iter::once(route))
            .filter_map(|key| self.0.get(key).map(|rules| (key, rules)))
    }
}

#[derive(Default)]
pub(crate) struct SelectionPolicyMemo(std::sync::Mutex<Vec<ExclusionMemoEntry>>);

struct ExclusionMemoEntry {
    settings: Arc<CompiledPolicy>,
    consumer: String,
    pinned: bool,
    // Only entity-policy inputs belong here, never account or availability
    // data. Each route carries what it costs and whether an API key serving it
    // is plan-covered by its cost setting.
    routes: Vec<(String, RouteCost, bool)>,
    exclusions: Vec<String>,
}

impl SelectionPolicyMemo {
    pub(crate) fn exclusions(
        &self,
        config: &LiveConfig,
        consumer: &str,
        facts: &[ModelFact],
        pinned: bool,
        key_plan_covered: &std::collections::HashSet<String>,
        free: &std::collections::HashSet<String>,
    ) -> Vec<String> {
        let routes: Vec<_> = facts
            .iter()
            .map(|fact| {
                let route = striatum_core::fact_route_key(fact);
                let covered = key_plan_covered.contains(&route);
                let cost = RouteCost::of(fact, free.contains(&route));
                (route, cost, covered)
            })
            .collect();
        let mut entries = self.0.lock().unwrap();
        if let Some(entry) = entries.iter().find(|entry| {
            Arc::ptr_eq(&entry.settings, &config.compiled)
                && entry.consumer == consumer
                && entry.pinned == pinned
                && entry.routes == routes
        }) {
            return entry.exclusions.clone();
        }
        let exclusions = config.selection_exclusions(consumer, &routes, pinned);
        entries.push(ExclusionMemoEntry {
            settings: config.compiled.clone(),
            consumer: consumer.into(),
            pinned,
            routes,
            exclusions: exclusions.clone(),
        });
        exclusions
    }
}

/// What a request to a route costs, as far as the built-in naming rules care.
/// Unless the settings say otherwise, routing never picks a route by itself
/// that costs money per use, or one that costs nothing: some free models train
/// on the texts they get, so a person has to allow them.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum RouteCost {
    /// A plan pays, or nobody knows the price.
    #[default]
    Covered,
    PayPerUse,
    Free,
}

impl RouteCost {
    /// `free` comes from [`crate::plan_coverage::free_routes`], which looks at
    /// all models of a provider together.
    pub(crate) fn of(fact: &ModelFact, free: bool) -> Self {
        if free {
            Self::Free
        } else {
            fact.billing_plane.as_ref().into()
        }
    }

    /// Whether the route needs naming when no setting decides. A plan that
    /// covers a key lifts the rule for paid use, not the one for free models.
    fn needs_naming(self, subscription: Option<bool>, key_plan_covered: bool) -> bool {
        match self {
            Self::Covered => false,
            Self::PayPerUse => {
                !crate::plan_coverage::route_plan_covered(subscription, key_plan_covered)
            }
            Self::Free => true,
        }
    }
}

impl From<Option<&striatum_core::billing::BillingPlane>> for RouteCost {
    fn from(plane: Option<&striatum_core::billing::BillingPlane>) -> Self {
        if default_pin_only(plane) {
            Self::PayPerUse
        } else {
            Self::Covered
        }
    }
}

fn default_pin_only(plane: Option<&striatum_core::billing::BillingPlane>) -> bool {
    plane.is_some_and(|plane| {
        striatum_core::billing::is_api_metered_auth_method(&plane.auth_method)
            && plane.kind != "quota_proxy"
    })
}

#[cfg(all(test, any(target_os = "linux", target_os = "macos", windows)))]
#[tokio::test]
async fn panel_policy_memo_matches_uncached_verdicts() {
    use crate::routing_v1::request_cpu_bench::{production_fixture, FIXTURE_NOW};
    let _clock = crate::InjectedClock::set(FIXTURE_NOW);
    let fixture = production_fixture();
    let original = fixture.operator_config();
    let mut facts = fixture.store().get_facts().unwrap();
    assert_eq!(facts.len(), 800);
    let mut consumers: Vec<_> = crate::select_policy::Consumer::ALL
        .iter()
        .map(|consumer| consumer.exclusion_group())
        .map(str::to_owned)
        .collect();
    consumers.extend(original.config.consumers.keys().cloned());
    consumers.extend(crate::routing_v1::consumers::effective(&original).names());
    consumers.extend(
        [
            "mc.dream",
            "mc.dream.curate",
            "mcx",
            "mason.review",
            "unknown.child",
        ]
        .map(str::to_owned),
    );
    consumers.sort();
    consumers.dedup();
    let memo = SelectionPolicyMemo::default();
    let check = |config: &LiveConfig, facts: &[ModelFact]| {
        for consumer in &consumers {
            for pinned in [false, true] {
                let expected: Vec<_> = facts
                    .iter()
                    .filter_map(|fact| {
                        let route = striatum_core::fact_route_key(fact);
                        config
                            .config
                            .uncached_refusal(
                                consumer,
                                &route,
                                pinned,
                                RouteCost::of(fact, false),
                                false,
                                PinOnlyScope::ProviderAndModel,
                            )
                            .is_some()
                            .then_some(route)
                    })
                    .collect();
                assert_eq!(
                    memo.exclusions(
                        config,
                        consumer,
                        facts,
                        pinned,
                        &Default::default(),
                        &Default::default()
                    ),
                    expected,
                    "{consumer} pinned={pinned}"
                );
                let entries = memo.0.lock().unwrap().len();
                assert_eq!(
                    memo.exclusions(
                        config,
                        consumer,
                        facts,
                        pinned,
                        &Default::default(),
                        &Default::default()
                    ),
                    expected
                );
                assert_eq!(
                    memo.0.lock().unwrap().len(),
                    entries,
                    "identical inputs must hit the memo"
                );
                for fact in facts {
                    let route = striatum_core::fact_route_key(fact);
                    for (cost, covered) in [
                        (RouteCost::Covered, false),
                        (RouteCost::PayPerUse, false),
                        (RouteCost::PayPerUse, true),
                        (RouteCost::Free, true),
                    ] {
                        for scope in [PinOnlyScope::ProviderAndModel, PinOnlyScope::Model] {
                            assert_eq!(
                                config.entity_refusal(
                                    consumer, &route, pinned, cost, covered, scope
                                ),
                                config.config.uncached_refusal(
                                    consumer, &route, pinned, cost, covered, scope
                                ),
                                "{consumer} {route} pinned={pinned} cost={cost:?} covered={covered}"
                            );
                        }
                    }
                }
            }
        }
    };
    check(&original, &facts);
    fixture.edit_config(|config| {
        config["providers"]["cpu-provider-0"] = serde_json::json!({
            "only_for":["mc", "mason"], "not_for":["mc"], "pin_only":true,
            "automatic_for":["mason"], "models":["model-0", "model-1"]
        });
        // Both levels of both fields: a provider list over a pin-only model,
        // a model list over a pin-only provider, and a list with no pin_only,
        // which matters only for metered routes.
        config["providers"]["cpu-provider-1"] = serde_json::json!({
            "pin_only":true, "automatic_for":["mc.dream", "mason"]
        });
        config["models"]["cpu-provider-1/model-0"] = serde_json::json!({"pin_only":true});
        config["models"]["cpu-provider-1/model-1"] = serde_json::json!({"automatic_for":[]});
        config["providers"]["cpu-provider-2"] = serde_json::json!({"automatic_for":["mason"]});
        config["models"]["cpu-provider-0/model-0"] = serde_json::json!({
            "only_for":["mc.dream"], "not_for":[], "pin_only":false,
            "subscription":false, "pin_only_for":["mc.dream"]
        });
        config["models"]["cpu-provider-0/model-0/nested"] = serde_json::json!({
            "only_for":["mason"], "not_for":["mason.review"], "pin_only_for":[], "subscription":true,
            "automatic_for":["mason"]
        });
    });
    let reloaded = fixture.operator_config();
    assert!(!Arc::ptr_eq(&original.compiled, &reloaded.compiled));
    // Reuse one memo across snapshots, routes and billing-plane changes to
    // prove that none of those inputs can inherit an earlier exclusion vector.
    check(&reloaded, &facts);
    let mut nested = facts[0].clone();
    nested.provider_id = "cpu-provider-0".into();
    nested.model_id = "model-0/nested/deep".into();
    facts = vec![nested];
    check(&reloaded, &facts);
    for (auth_method, kind) in [
        ("apikey", "api"),
        ("apikey", "quota_proxy"),
        ("oauth", "subscription"),
    ] {
        facts[0].billing_plane = Some(striatum_core::billing::BillingPlane {
            provider_id: "cpu-provider-0".into(),
            auth_method: auth_method.into(),
            kind: kind.into(),
            selection_reason: "policy differential".into(),
            rates: BTreeMap::new(),
        });
        check(&reloaded, &facts);
    }
    // A route without an explicit subscription or pin-only mark must follow
    // its billing plane, even when the same request memo saw another plane.
    facts[0].provider_id = "cpu-provider-9".into();
    facts[0].model_id = "unconfigured".into();
    for (auth_method, kind) in [
        ("apikey", "api"),
        ("apikey", "quota_proxy"),
        ("oauth", "subscription"),
    ] {
        facts[0].billing_plane.as_mut().unwrap().auth_method = auth_method.into();
        facts[0].billing_plane.as_mut().unwrap().kind = kind.into();
        check(&reloaded, &facts);
    }
    facts[0].provider_id = "cpu-provider-0".into();
    facts[0].model_id = "model-0/nested/deep".into();
    let patched = reloaded
        .with_model_policy_patch(&BTreeMap::from([(
            "cpu-provider-0/model-0/nested".into(),
            super::ModelPolicyPatch {
                not_for: Some(vec!["mc".into()]),
                ..Default::default()
            },
        )]))
        .unwrap();
    check(&patched, &facts);
    check(&original, &facts);
}

impl RoutingConfigFile {
    /// Derive the pin-only list, the consumer exclusion groups and the
    /// subscription list from the provider and model rules. A policy patch
    /// that edits those rules must run this again, or the derived lists keep
    /// the unpatched rules.
    pub(super) fn derive_entity_lists(&mut self) -> Result<(), String> {
        let mut exclusion_groups = serde_json::Map::new();
        let mut global = Vec::new();
        let mut subscription = Vec::new();
        let entities: Vec<(&str, &EntityPolicy)> = self
            .providers
            .iter()
            .map(|(key, provider)| (key.as_str(), &provider.rules))
            .chain(
                self.model_routing
                    .models
                    .iter()
                    .map(|(key, model)| (key.as_str(), &model.rules)),
            )
            .collect();
        for (key, rules) in &entities {
            for name in rules
                .only_for
                .iter()
                .chain(rules.not_for.iter())
                .chain(rules.automatic_for.iter())
                .flatten()
            {
                if name.split('.').any(str::is_empty) || name.chars().any(char::is_whitespace) {
                    return Err(format!("{key}: invalid consumer pattern {name:?}"));
                }
            }
            // This list has no consumer, so a route some tasks may choose
            // automatically is still pin-only here. Selection for a known
            // consumer reads `LiveConfig::routing_policy_for` instead.
            if let Some(value) = rules.pin_only {
                global.push(if value {
                    key.to_string()
                } else {
                    format!("-{key}")
                });
            }
            if let Some(value) = rules.subscription {
                subscription.push(if value {
                    key.to_string()
                } else {
                    format!("-{key}")
                });
            }
        }
        global.sort_by_key(|key| (key.trim_start_matches('-').split('/').count(), key.clone()));
        subscription
            .sort_by_key(|key| (key.trim_start_matches('-').split('/').count(), key.clone()));
        exclusion_groups.insert("all".into(), serde_json::json!(global));
        for consumer in crate::select_policy::Consumer::ALL {
            let id = consumer.exclusion_group();
            let exclusions = self.consumer_exclusions(consumer.id());
            exclusion_groups.insert(id.into(), serde_json::json!(exclusions));
        }
        self.model_routing.exclude =
            serde_json::from_value(serde_json::Value::Object(exclusion_groups))
                .map_err(|error| error.to_string())?;
        self.model_routing.subscription = subscription;
        Ok(())
    }

    /// Materialize the temporary interfaces used by the existing selection pass.
    /// Only the entity-shaped fields are read from disk; the grouped views are
    /// rebuilt atomically with each validated snapshot.
    pub(super) fn prepare(&mut self) -> Result<(), String> {
        self.derive_entity_lists()?;
        let mut pins = serde_json::Map::new();
        for (name, policy) in &self.consumers {
            if name.is_empty() || name.chars().any(char::is_whitespace) {
                return Err(format!("consumer id {name:?} must be one non-empty word"));
            }
            for pin in policy.ladder.iter().flatten() {
                if cortexkit_role_routing::select::RouteRef::parse_pin(pin).is_none() {
                    return Err(format!("consumers.{name}.ladder: invalid pin {pin:?}"));
                }
            }
            for value in [&policy.runner, &policy.owner].into_iter().flatten() {
                if value.is_empty() || value.chars().any(char::is_whitespace) {
                    return Err(format!(
                        "consumers.{name}: runner and owner must be one non-empty word"
                    ));
                }
            }
            // Scoring refuses demand outside 0..=100, so a value that loaded
            // would fail every automatic request of this consumer.
            for (field, value) in [("iq", policy.iq), ("eq", policy.eq)] {
                if value.is_some_and(|value| !(0.0..=100.0).contains(&value)) {
                    return Err(format!(
                        "consumers.{name}.{field} must be a number from 0 to 100"
                    ));
                }
            }
            if let Some(pin) = &policy.pin {
                Pins {
                    synthesizer: Some(pin.clone()),
                    ..Pins::default()
                }
                .validate()
                .map_err(|error| {
                    error.replace(
                        "model_routing.pins.synthesizer",
                        &format!("consumers.{name}.pin"),
                    )
                })?;
            }
            if is_slot(name) {
                let mut rest = serde_json::to_value(policy).unwrap();
                rest.as_object_mut().unwrap().remove("pin");
                rest.as_object_mut().unwrap().remove("service_tier");
                rest.as_object_mut().unwrap().remove("service_tiers");
                if rest
                    .as_object()
                    .unwrap()
                    .values()
                    .any(|value| !value.is_null() && value != &serde_json::json!({}))
                {
                    return Err(format!("consumers.{name} is a pinned slot and accepts only pin, service_tier and service_tiers"));
                }
                if let Some(pin) = &policy.pin {
                    let mut value = serde_json::to_value(pin).unwrap();
                    if name == "lab_planner" {
                        value.as_object_mut().unwrap().remove("variant");
                    }
                    pins.insert(name.clone(), value);
                }
            }
            for (project, policy) in &policy.projects {
                self.model_routing
                    .project_pins
                    .entry(project.clone())
                    .or_default()
                    .insert(name.clone(), policy.pin.clone());
            }
        }
        self.model_routing.pins = serde_json::from_value(serde_json::Value::Object(pins))
            .map_err(|error| error.to_string())?;
        self.model_routing.pins.synthesizer = crate::config_policy::consumer_entry(
            &self.consumers,
            crate::config_policy::ATHENA_SYNTHESIZER_CONSUMER,
        )
        .and_then(|policy| policy.pin.clone());
        self.model_routing.consumers = Some(
            self.consumers
                .keys()
                .filter(|id| !is_slot(id) || id.as_str() == "synthesizer")
                .cloned()
                .collect(),
        );
        self.model_routing.runners = Some(self.runners.clone());
        for (id, provider) in &self.providers {
            if id.is_empty() || id.chars().any(char::is_whitespace) || id.contains('/') {
                return Err(format!("invalid provider id {id:?}"));
            }
            if provider.prompt_cache == Some(false) {
                self.model_routing
                    .providers_without_prompt_cache
                    .push(id.clone());
            }
            if let Some(value) = provider.subscription_multiplier {
                self.model_routing
                    .subscription_multipliers
                    .insert(id.clone(), value);
            }
            if let Some(value) = provider.keep_free_percent {
                self.model_routing
                    .keep_free_percent
                    .insert(id.clone(), value);
            }
        }
        Ok(())
    }
}

impl LiveConfig {
    /// Clone settings for one evaluation. A pricing experiment never publishes
    /// the clone into the live cache or writes the operator's settings file.
    pub(crate) fn with_pricing_patch(&self, patch: &super::PricingPatch) -> Result<Self, String> {
        let mut patched = self.clone();
        if let Some(mode) = patch.overqualification {
            let section = &mut patched.config.model_routing.overqualification;
            section.mode = Some(mode);
            // A mode-only preview chooses the fixed cost-scaled curve without
            // reinterpreting any legacy additive tuning in the live settings.
            if mode == super::OverqualificationMode::CostScaled {
                section.threshold = None;
                section.doubling = None;
                section.base = None;
            }
            section.resolve()?;
        }
        for (id, mode) in patch.banked_resets.iter().flatten() {
            if id.is_empty() || id.chars().any(char::is_whitespace) || id.contains('/') {
                return Err(format!("invalid provider id {id:?}"));
            }
            patched
                .config
                .providers
                .entry(id.clone())
                .or_default()
                .banked_resets = *mode;
        }
        Ok(Self::new(patched.config, patched.document))
    }

    pub(crate) fn with_model_policy_patch(
        &self,
        models: &std::collections::BTreeMap<String, super::ModelPolicyPatch>,
    ) -> Result<Self, String> {
        let mut patched = self.clone();
        for (route, patch) in models {
            if super::parse_model_key(route, None).is_none() {
                return Err(format!("invalid provider/model key {route:?}"));
            }
            let rules = &mut patched
                .config
                .model_routing
                .models
                .entry(route.clone())
                .or_default()
                .rules;
            if let Some(value) = &patch.pin_only_for {
                rules.pin_only_for = Some(value.clone());
            }
            if let Some(value) = patch.pin_only {
                rules.pin_only = Some(value);
            }
            if let Some(value) = &patch.automatic_for {
                rules.automatic_for = Some(value.clone());
            }
            if let Some(value) = &patch.not_for {
                rules.not_for = Some(value.clone());
            }
            if let Some(value) = &patch.only_for {
                rules.only_for = Some(value.clone());
            }
        }
        patched.config.derive_entity_lists()?;
        Ok(Self::new(patched.config, patched.document))
    }

    pub(crate) fn route_policy_refusal(&self, consumer: &str, route: &str) -> Option<String> {
        self.route_policy_refusal_with_pin(consumer, route, false)
    }

    pub(crate) fn route_policy_refusal_with_pin(
        &self,
        consumer: &str,
        route: &str,
        pinned: bool,
    ) -> Option<String> {
        self.route_policy_refusal_with_pin_and_setting(consumer, route, pinned)
            .map(|(detail, _)| detail)
    }

    /// The refusal prose for `route.what_if`, with the JSON pointer of the
    /// rule that refused the route. The pointer comes from the same refusal
    /// as the prose, so callers must use both together: a refusal computed
    /// with different pinning or billing inputs can name a different rule.
    pub(crate) fn route_policy_refusal_with_pin_and_setting(
        &self,
        consumer: &str,
        route: &str,
        pinned: bool,
    ) -> Option<(String, String)> {
        self.entity_refusal(
            consumer,
            route,
            pinned,
            RouteCost::Covered,
            false,
            PinOnlyScope::ProviderAndModel,
        )
        .map(|refusal| {
            let setting = refusal.source.setting();
            (refusal.detail, setting)
        })
    }

    /// `key_plan_covered`: an API key serving `route` is plan-covered by its
    /// vault cost setting (see [`crate::plan_coverage`]).
    pub(crate) fn exclusion_setting(
        &self,
        consumer: &str,
        route: &str,
        cost: impl Into<RouteCost>,
        key_plan_covered: bool,
    ) -> Option<String> {
        self.entity_refusal(
            consumer,
            route,
            false,
            cost.into(),
            key_plan_covered,
            PinOnlyScope::ProviderAndModel,
        )
        .map(|refusal| refusal.source.setting())
    }

    /// The operator policy as it applies to `consumer`. The shared policy lists
    /// every pin-only provider and model; this one leaves out those whose
    /// `automatic_for` names the consumer.
    pub(crate) fn routing_policy_for(
        &self,
        consumer: &str,
    ) -> std::borrow::Cow<'_, striatum_core::launch_policy::CompiledRoutingPolicy> {
        let shared = self.compiled_routing_policy();
        if !self.compiled.has_automatic_for {
            return std::borrow::Cow::Borrowed(shared);
        }
        std::borrow::Cow::Owned(
            striatum_core::launch_policy::CompiledRoutingPolicy::compile(ModelRoutingPolicyInput {
                exclude: self.config.pin_only_exclusions(consumer),
                ..shared.input.clone()
            }),
        )
    }

    /// Resolve entity restrictions from this snapshot for the full request name.
    /// Unknown roots have no matching consumer group, just as undotted unknown names do.
    pub fn consumer_exclusions(&self, consumer: &str) -> Vec<String> {
        if crate::select_policy::Consumer::from_id(consumer).is_none() {
            return Vec::new();
        }
        self.config.consumer_exclusions(consumer)
    }

    pub fn dotted_rule_refusal(&self, consumer: &str, route: &str) -> Option<String> {
        self.entity_refusal(
            consumer,
            route,
            false,
            RouteCost::Covered,
            false,
            PinOnlyScope::ProviderAndModel,
        )
        .and_then(|refusal| refusal.dotted.then_some(refusal.detail))
    }

    /// Contract slot names look up an operator-configured pin, not a caller's
    /// consumer defaults. The older slot-pin reads still use `slot_pin` and
    /// `config_policy::slot_consumer`'s reserved slot list.
    pub(crate) fn select_slot_pin(&self, slot: &str) -> Option<String> {
        let pin = crate::config_policy::consumer_entry(&self.config.consumers, slot)?
            .pin
            .as_ref()?;
        Some(pin.variant.as_ref().map_or_else(
            || pin.model.clone(),
            |variant| format!("{}:{variant}", pin.model),
        ))
    }

    pub fn slot_pin(&self, slot: &str) -> Option<&crate::config_policy::SynthesizerPin> {
        crate::config_policy::consumer_entry(&self.config.consumers, slot)?
            .pin
            .as_ref()
    }
    pub fn consumer_policy(
        &self,
        consumer: &str,
        request: &ConsumerPolicy,
        declared: &BTreeMap<String, ConsumerPolicy>,
    ) -> ConsumerPolicy {
        resolve_consumer_policy(consumer, &self.config.consumers, request, declared)
    }

    pub(crate) fn consumer_workload(&self, consumer: &str) -> Option<&str> {
        self.config
            .consumers
            .iter()
            .filter(|(name, _)| crate::config_policy::consumer_matches(name, consumer))
            .filter_map(|(name, policy)| Some((name, policy.workload.as_deref()?)))
            .max_by_key(|(name, _)| crate::config_policy::consumer_specificity(name))
            .map(|(_, workload)| workload)
    }

    /// Explicit pins bypass `pin_only` and `pin_only_for`, but never a
    /// provider/model `only_for` or `not_for` restriction. Without a pin,
    /// `automatic_for` lifts `pin_only` for the consumers it names.
    pub fn route_allowed(&self, consumer: &str, route: &str, pinned: bool) -> bool {
        self.entity_refusal(
            consumer,
            route,
            pinned,
            RouteCost::Covered,
            false,
            PinOnlyScope::ProviderAndModel,
        )
        .is_none()
    }

    /// A named pin is enough for the reachability report; only restrictions
    /// that leave no possible consumer remove the route from the report.
    pub(crate) fn route_allowed_for_any_consumer(&self, route: &str) -> bool {
        self.config
            .refusal_with_models(
                None,
                route,
                true,
                RouteCost::Covered,
                false,
                PinOnlyScope::ProviderAndModel,
                self.compiled.entities.matching(route),
            )
            .is_none()
    }

    /// Media engines have no subscription alternative, so chat provider pin-only
    /// rules must not disable automatic media choice. Model pin-only rules still
    /// bind; the built-in rule requiring metered chat routes to be pinned does not.
    pub(crate) fn media_route_allowed(&self, consumer: &str, route: &str, pinned: bool) -> bool {
        self.entity_refusal(
            consumer,
            route,
            pinned,
            RouteCost::Covered,
            false,
            PinOnlyScope::Model,
        )
        .is_none()
    }

    /// Metered billing needs an explicit pin, and so does a route that costs
    /// nothing (see [`RouteCost`]), unless the operator opts the
    /// provider or route into automatic selection, or an API key serving the
    /// route is plan-covered by its vault cost setting (`key_plan_covered`)
    /// and no subscription setting says otherwise. Quota-backed API plans are
    /// subscriptions; an unknown API price is not permission to spend.
    pub(crate) fn route_allowed_on_plane(
        &self,
        consumer: &str,
        route: &str,
        pinned: bool,
        cost: impl Into<RouteCost>,
        key_plan_covered: bool,
    ) -> bool {
        self.entity_refusal(
            consumer,
            route,
            pinned,
            cost.into(),
            key_plan_covered,
            PinOnlyScope::ProviderAndModel,
        )
        .is_none()
    }

    /// `cost` already holds the route's resolved class, so no plan setting is
    /// left to look at: pay-per-use here means that no plan covers the route.
    pub(crate) fn route_allowed_with_default(
        &self,
        consumer: &str,
        route: &str,
        pinned: bool,
        cost: RouteCost,
    ) -> bool {
        self.entity_refusal(
            consumer,
            route,
            pinned,
            cost,
            false,
            PinOnlyScope::ProviderAndModel,
        )
        .is_none()
    }

    /// [`Self::route_allowed_on_plane`] with only the rules set on `within` and
    /// on everything broader than it: a provider, or a model key that is the
    /// route or a slash-delimited prefix of it. An empty `within` leaves only
    /// the built-in rule, which always sees every `subscription` mark on the
    /// route because that mark describes billing. A provider's `models` list is
    /// left out, so a provider id is a valid `route` too: it stands for a model
    /// without its own rules.
    pub(crate) fn rules_allow_within(
        &self,
        consumer: &str,
        route: &str,
        within: &str,
        pinned: bool,
        cost: impl Into<RouteCost>,
        key_plan_covered: bool,
    ) -> bool {
        let provider = route.split('/').next().unwrap_or(route);
        let built_in = self.built_in_naming(route, cost.into(), key_plan_covered);
        RoutingConfigFile::rules_refusal(
            self.config
                .providers
                .get(provider)
                .filter(|_| !within.is_empty())
                .map(|provider| &provider.rules),
            Some(consumer),
            route,
            pinned,
            |_| built_in,
            PinOnlyScope::ProviderAndModel,
            self.compiled
                .entities
                .matching(route)
                .filter(|(key, _)| key.len() <= within.len()),
        )
        .is_none()
    }

    /// Whether a built-in rule asks requests to name
    /// `target`, a provider or a route, when no `pin_only` setting decides.
    pub(crate) fn pin_only_by_default(
        &self,
        target: &str,
        cost: impl Into<RouteCost>,
        key_plan_covered: bool,
    ) -> bool {
        self.built_in_naming(target, cost.into(), key_plan_covered)
            .is_some()
    }

    fn built_in_naming(
        &self,
        target: &str,
        cost: RouteCost,
        key_plan_covered: bool,
    ) -> Option<RouteCost> {
        let provider = target.split('/').next().unwrap_or(target);
        let subscription = self
            .rules_at(provider)
            .into_iter()
            .chain(
                self.compiled
                    .entities
                    .matching(target)
                    .map(|(_, rules)| rules),
            )
            .filter_map(|rules| rules.subscription)
            .last();
        cost.needs_naming(subscription, key_plan_covered)
            .then_some(cost)
    }

    /// The rules set on exactly `key`, a provider or a model key.
    pub(crate) fn rules_at(&self, key: &str) -> Option<&EntityPolicy> {
        self.config.entity_rules(key)
    }

    /// The model keys the settings have an entry for, in no particular order.
    pub(crate) fn model_keys(&self) -> impl Iterator<Item = &String> {
        self.config.model_routing.models.keys()
    }

    /// The provider ids the settings have an entry for.
    pub(crate) fn provider_keys(&self) -> impl Iterator<Item = &String> {
        self.config.providers.keys()
    }

    /// The consumers entries of the settings, without the pinned slots.
    pub(crate) fn consumer_entries(&self) -> impl Iterator<Item = (&String, &ConsumerPolicy)> {
        self.config
            .consumers
            .iter()
            .filter(|(name, _)| !is_slot(name))
    }

    /// A copy of these settings with the rules of one provider or model
    /// replaced, for trying out an edit. It skips validation and is never
    /// published: whoever keeps the edit validates the edited document.
    pub(crate) fn with_rules_at(&self, key: &str, rules: EntityPolicy) -> Self {
        let mut config = self.config.clone();
        if key.contains('/') {
            config
                .model_routing
                .models
                .entry(key.into())
                .or_default()
                .rules = rules;
        } else {
            config.providers.entry(key.into()).or_default().rules = rules;
        }
        Self::new(config, None)
    }

    fn entity_refusal<'a>(
        &self,
        consumer: &str,
        route: &'a str,
        pinned: bool,
        cost: RouteCost,
        key_plan_covered: bool,
        scope: PinOnlyScope,
    ) -> Option<EntityRefusal<'a>> {
        self.config.refusal_with_models(
            Some(consumer),
            route,
            pinned,
            cost,
            key_plan_covered,
            scope,
            self.compiled.entities.matching(route),
        )
    }

    /// The routes, with their cost and whether a plan covers their API key, that
    /// `consumer` can't use.
    fn selection_exclusions(
        &self,
        consumer: &str,
        routes: &[(String, RouteCost, bool)],
        pinned: bool,
    ) -> Vec<String> {
        routes
            .iter()
            .filter(|(route, cost, covered)| {
                !self.route_allowed_on_plane(consumer, route, pinned, *cost, *covered)
            })
            .map(|(route, ..)| route.clone())
            .collect()
    }
}

impl RoutingConfigFile {
    /// Whether some `automatic_for` names a consumer. An empty list lifts
    /// nothing, so when all are empty the shared policy fits every consumer.
    pub(super) fn has_automatic_for(&self) -> bool {
        self.providers
            .values()
            .map(|provider| &provider.rules)
            .chain(self.model_routing.models.values().map(|model| &model.rules))
            .filter_map(|rules| rules.automatic_for.as_ref())
            .any(|consumers| !consumers.is_empty())
    }

    /// The pin-only providers and models for one consumer, in the same list
    /// grammar as the shared pin-only list: a leading `-` lifts a broader entry.
    fn pin_only_exclusions(&self, consumer: &str) -> Vec<String> {
        // Resolve each key the way a route under it resolves, provider first and
        // then every configured model prefix. `inclusive` decides whether the
        // key's own entry takes part, so the parent state excludes it.
        let binds = |key: &str, inclusive: bool| {
            let mut rule = PinOnlyRule::default();
            let ends = key
                .match_indices('/')
                .map(|(end, _)| end)
                .chain(inclusive.then_some(key.len()));
            for (level, end) in ends.enumerate() {
                if let Some(rules) = self.entity_rules(&key[..end]) {
                    rule.apply(level, RuleSource::Model(key, "pin_only"), rules);
                }
            }
            rule.binding(Some(consumer)).is_some()
        };
        let mut exclusions: Vec<String> = self
            .providers
            .iter()
            .map(|(key, provider)| (key, &provider.rules))
            .chain(
                self.model_routing
                    .models
                    .iter()
                    .map(|(key, model)| (key, &model.rules)),
            )
            .filter(|(_, rules)| rules.pin_only.is_some() || rules.automatic_for.is_some())
            .filter_map(|(key, _)| {
                if binds(key, true) {
                    Some(key.clone())
                } else {
                    binds(key, false).then(|| format!("-{key}"))
                }
            })
            .collect();
        exclusions.sort_by_key(|key| (key.trim_start_matches('-').split('/').count(), key.clone()));
        exclusions
    }

    /// The rules set on exactly `key`, a provider or a model prefix.
    fn entity_rules(&self, key: &str) -> Option<&EntityPolicy> {
        if key.contains('/') {
            self.model_routing.models.get(key).map(|model| &model.rules)
        } else {
            self.providers.get(key).map(|provider| &provider.rules)
        }
    }

    fn consumer_exclusions(&self, consumer: &str) -> Vec<String> {
        // Resolve `only_for` and `not_for` field by field, provider first and
        // then every configured model prefix shortest first, the same
        // inheritance the per-route refusal uses. `inclusive` decides whether
        // the key's own entry takes part, so the parent state excludes it.
        let excluded = |key: &str, inclusive: bool| {
            let (mut only_for, mut not_for) = (None, None);
            let ends = key
                .match_indices('/')
                .map(|(end, _)| end)
                .chain(inclusive.then_some(key.len()));
            for rules in ends.filter_map(|end| self.entity_rules(&key[..end])) {
                only_for = rules.only_for.as_ref().or(only_for);
                not_for = rules.not_for.as_ref().or(not_for);
            }
            only_for.is_some_and(|names: &Vec<String>| {
                !names.iter().any(|name| consumer_matches(name, consumer))
            }) || not_for.is_some_and(|names: &Vec<String>| {
                names.iter().any(|name| consumer_matches(name, consumer))
            })
        };
        let entities = self
            .providers
            .iter()
            .map(|(key, provider)| (key, &provider.rules))
            .chain(
                self.model_routing
                    .models
                    .iter()
                    .map(|(key, model)| (key, &model.rules)),
            );
        let mut exclusions = Vec::new();
        for (key, rules) in entities {
            if rules.only_for.is_some() || rules.not_for.is_some() {
                if excluded(key, true) {
                    exclusions.push(key.clone());
                } else if excluded(key, false) {
                    exclusions.push(format!("-{key}"));
                }
            }
        }
        exclusions.sort_by_key(|key| (key.trim_start_matches('-').split('/').count(), key.clone()));
        exclusions
    }

    /// Why this config refuses `route` for `consumer`, naming the config rule
    /// that refuses it, or `None` when the route is allowed. Explicit pins
    /// bypass `pin_only` and `pin_only_for`, but never a provider/model
    /// `only_for` or `not_for` restriction, nor a provider's `models` list. The most specific
    /// `models` entry that sets a rule replaces the provider's rule.
    /// `automatic_for` lifts only `pin_only` (see [`PinOnlyRule`]): a consumer
    /// that `pin_only_for` also names still needs a pin.
    pub(super) fn route_refusal(
        &self,
        consumer: &str,
        route: &str,
        pinned: bool,
    ) -> Option<String> {
        let index = EntityPolicyIndex::compile(self);
        self.refusal_with_models(
            Some(consumer),
            route,
            pinned,
            RouteCost::Covered,
            false,
            PinOnlyScope::ProviderAndModel,
            index.matching(route),
        )
        .map(|refusal| refusal.detail)
    }

    #[cfg(test)]
    fn uncached_refusal<'a>(
        &'a self,
        consumer: &str,
        route: &'a str,
        pinned: bool,
        cost: RouteCost,
        key_plan_covered: bool,
        pin_only_scope: PinOnlyScope,
    ) -> Option<EntityRefusal<'a>> {
        // Preserve the original full-map scan as an independent matching oracle.
        let mut models: Vec<_> = self
            .model_routing
            .models
            .iter()
            .filter(|(key, _)| route == key.as_str() || route.starts_with(&format!("{key}/")))
            .collect();
        models.sort_by_key(|(key, _)| key.len());
        self.refusal_with_models(
            Some(consumer),
            route,
            pinned,
            cost,
            key_plan_covered,
            pin_only_scope,
            models
                .into_iter()
                .map(|(key, model)| (key.as_str(), &model.rules)),
        )
    }

    fn refusal_with_models<'a, 'rules>(
        &'rules self,
        consumer: Option<&str>,
        route: &'a str,
        pinned: bool,
        cost: RouteCost,
        key_plan_covered: bool,
        pin_only_scope: PinOnlyScope,
        models: impl Iterator<Item = (&'a str, &'rules EntityPolicy)>,
    ) -> Option<EntityRefusal<'a>> {
        let provider = route.split('/').next().unwrap_or(route);
        let refusal = Self::rules_refusal(
            self.providers.get(provider).map(|policy| &policy.rules),
            consumer,
            route,
            pinned,
            |subscription| {
                cost.needs_naming(subscription, key_plan_covered)
                    .then_some(cost)
            },
            pin_only_scope,
            models,
        );
        if refusal.is_some() {
            return refusal;
        }
        let listed = self.providers.get(provider)?.models.as_ref()?;
        let served = listed.iter().any(|model| {
            route
                .strip_prefix(&format!("{provider}/"))
                .is_some_and(|tail| tail == model || tail.starts_with(&format!("{model}/")))
        });
        (!served).then(|| {
            let source = RuleSource::Provider(provider, "models");
            EntityRefusal::new(
                source,
                format!("{source} {listed:?} does not list the model"),
                false,
            )
        })
    }

    /// The refusal the given provider and model rules give on their own,
    /// leaving out a provider's `models` list. `built_in` gets the
    /// `subscription` mark of these rules and names the cost for which a
    /// built-in rule asks for a pin, if any.
    #[allow(clippy::too_many_arguments)]
    fn rules_refusal<'a, 'rules>(
        provider_rules: Option<&'rules EntityPolicy>,
        consumer: Option<&str>,
        route: &'a str,
        pinned: bool,
        built_in: impl FnOnce(Option<bool>) -> Option<RouteCost>,
        pin_only_scope: PinOnlyScope,
        models: impl Iterator<Item = (&'a str, &'rules EntityPolicy)>,
    ) -> Option<EntityRefusal<'a>> {
        let provider = route.split('/').next().unwrap_or(route);
        let provider_pin_rules =
            provider_rules.filter(|_| matches!(pin_only_scope, PinOnlyScope::ProviderAndModel));
        let provider_source = |field| RuleSource::Provider(provider, field);
        let mut only_for = provider_rules
            .and_then(|rules| rules.only_for.as_ref())
            .map(|names| (provider_source("only_for"), names));
        let mut not_for = provider_rules
            .and_then(|rules| rules.not_for.as_ref())
            .map(|names| (provider_source("not_for"), names));
        let mut pin_only = PinOnlyRule::default();
        if let Some(rules) = provider_pin_rules {
            pin_only.apply(0, provider_source("pin_only"), rules);
        }
        let mut subscription = provider_rules.and_then(|rules| rules.subscription);
        let mut pin_only_for = provider_pin_rules
            .and_then(|rules| rules.pin_only_for.as_ref())
            .map(|names| (provider_source("pin_only_for"), names));
        for (index, (key, rules)) in models.enumerate() {
            let model_source = |field| RuleSource::Model(key, field);
            if let Some(names) = &rules.only_for {
                only_for = Some((model_source("only_for"), names));
            }
            if let Some(names) = &rules.not_for {
                not_for = Some((model_source("not_for"), names));
            }
            pin_only.apply(index + 1, model_source("pin_only"), rules);
            if let Some(value) = rules.subscription {
                subscription = Some(value);
            }
            if let Some(names) = &rules.pin_only_for {
                pin_only_for = Some((model_source("pin_only_for"), names));
            }
        }
        // Flat-rate plans can use API-key authentication. A subscription mark
        // in the settings decides the class; without one, an API key whose
        // vault cost setting says a subscription includes it is plan-covered.
        // Neither overrides an operator's separate pin-only rule.
        if let Some(cost) = built_in(subscription) {
            pin_only.apply_built_in(cost);
        }
        if let Some((source, names)) = only_for {
            let allowed = |consumer| names.iter().any(|name| consumer_matches(name, consumer));
            // If an allowed prefix is itself blocked, all of its children are
            // blocked as well. If it is not blocked, the prefix itself is a witness.
            let admits = consumer.map_or_else(
                || {
                    names.iter().any(|name| {
                        !not_for.is_some_and(|(_, blocked)| {
                            blocked.iter().any(|prefix| consumer_matches(prefix, name))
                        })
                    })
                },
                allowed,
            );
            if !admits {
                return Some(EntityRefusal::new(
                    source,
                    format!(
                        "{source} {names:?} does not name {:?}",
                        consumer.unwrap_or_default()
                    ),
                    names.iter().any(|name| name.contains('.')),
                ));
            }
        }
        if let (Some((source, names)), Some(consumer)) = (not_for, consumer) {
            if let Some(name) = names.iter().find(|name| consumer_matches(name, consumer)) {
                return Some(EntityRefusal::new(
                    source,
                    format!("{source} lists {name:?}"),
                    name.contains('.'),
                ));
            }
        }
        if !pinned {
            if let Some(source) = pin_only.binding(consumer) {
                return Some(EntityRefusal::new(
                    source,
                    format!("{source} admits the route only when pinned"),
                    false,
                ));
            }
        }
        if let (Some((source, names)), Some(consumer)) = (pin_only_for, consumer) {
            if !pinned {
                if let Some(name) = names.iter().find(|name| consumer_matches(name, consumer)) {
                    return Some(EntityRefusal::new(
                        source,
                        format!("{source} lists {name:?}, so it admits the route only when pinned"),
                        name.contains('.'),
                    ));
                }
            }
        }
        None
    }

    /// Refuse a config that pins a consumer to a route its own rules refuse
    /// for that consumer. Routing applies a model or provider `only_for` /
    /// `not_for` and a provider's `models` list even to explicit pins, so such
    /// a pin could never be served: every request through it would fail at
    /// runtime with "pinned route unavailable" while the config loaded
    /// cleanly. Checked: each `consumers.<name>.pin` (a slot pin under the
    /// consumer its callers request it with, see [`slot_consumer`]) and each
    /// `consumers.<name>.projects.<project>.pin`.
    pub(super) fn validate_consumer_pins(&self) -> Result<(), String> {
        let refuse = |path: &str, consumer: &str, routes: &[String]| -> Result<(), String> {
            for route in routes {
                if let Some(rule) = self.route_refusal(consumer, route, true) {
                    return Err(format!(
                        "{path} pins {} but this config refuses route {route} for consumer {consumer:?}: {rule}",
                        routes[0]
                    ));
                }
            }
            Ok(())
        };
        for (name, policy) in &self.consumers {
            let consumer = slot_consumer(name).unwrap_or(name);
            if let Some(pin) = &policy.pin {
                let mut routes = vec![pin.model.clone()];
                if let (Some((provider, model)), Some(variant)) =
                    (pin.model.split_once('/'), pin.variant.as_deref())
                {
                    routes.push(make_route_key(provider, model, Some(variant)));
                }
                refuse(&format!("consumers.{name}.pin"), consumer, &routes)?;
            }
            for (project, project_policy) in &policy.projects {
                let Some(route) =
                    cortexkit_role_routing::select::RouteRef::parse_pin(&project_policy.pin)
                else {
                    continue;
                };
                let mut routes = vec![route.route_key()];
                if let Some(variant) = route.variant.as_deref() {
                    routes.push(make_route_key(&route.provider, &route.model, Some(variant)));
                }
                refuse(
                    &format!("consumers.{name}.projects.{project}.pin"),
                    name,
                    &routes,
                )?;
            }
        }
        Ok(())
    }
}
