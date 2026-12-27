use super::*;
use cortexkit_role_routing::select::{Requirements, RouteRef};

use crate::config_policy::ConsumerPolicy;
use crate::routing_v1::runners::{Registry, RunnerPolicies};
use crate::routing_v1::{classifier, consumers};

#[cfg(test)]
#[path = "ladder_tests.rs"]
mod tests;

#[derive(Serialize)]
struct LadderInventory<'a> {
    models: Vec<LadderModel<'a>>,
}

#[derive(Serialize)]
struct LadderModel<'a> {
    provider: &'a str,
    model: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    billing: Option<Billing>,
    choices: Vec<LadderChoice>,
}

#[derive(Serialize)]
struct LadderChoice {
    value: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    variant: Option<String>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ServingBilling {
    Keyless,
    Account(Billing),
}

impl ServingBilling {
    fn account(self) -> Option<Billing> {
        match self {
            Self::Keyless => None,
            Self::Account(billing) => Some(billing),
        }
    }
}

pub(crate) fn ladder_choices(
    store: &SqliteRouteStateStore,
    config: &config_overrides::LiveConfig,
    credentials: &BrocaCredentials,
    consumer: &str,
    consumers: &consumers::Registry,
) -> Result<serde_json::Value, ErrorBody> {
    let policy = config.consumer_policy(consumer, &ConsumerPolicy::default(), &consumers.policies);
    let catalog = ready_catalog(credentials)?;
    let serving_catalog = store.get_selection_catalog().map_err(store_error)?;
    let reasoning = serving_catalog.reasoning.as_deref().ok_or_else(not_ready)?;
    let (mut facts, aliases) = picker_facts(&serving_catalog.facts, credentials);
    // Keep exact identities from before any picker filters, including alias and
    // mode rows. The pin parser prefers them over a generated variant suffix.
    let exact_ids: HashSet<_> = facts
        .iter()
        .map(|fact| fact.route_id().capacity().to_owned_id())
        .collect();
    facts.retain(|fact| fact.mode_of.is_none());
    config.apply(&mut facts);
    let now = now_ms();
    crate::account_state::published(store, now as i64)
        .map_err(store_error)?
        .overlay_model_retirements(&mut facts);

    let classifier = classifier::matches_consumer(consumer);
    let registry = if classifier {
        Registry::classifier_for_preview(
            consumers,
            consumer,
            config,
            &policy,
            credentials,
            &facts,
            now,
        )
    } else {
        Registry::build_for_task(
            RunnerPolicies::for_consumer(config, &policy),
            credentials,
            &facts,
            now,
            None,
            &Requirements::iq(0),
        )
    };
    let runners: Vec<_> = registry
        .task_policies()
        .into_iter()
        .filter(|runner| {
            policy
                .runner
                .as_ref()
                .is_none_or(|name| name == &runner.module)
        })
        .collect();
    // Selection inherits login rules for a borrowed alias, but the alias is
    // not a catalog provider that a credential's `serves` can imply.
    let mut providers: broca_credentials::AuthCatalog = serving_catalog.facts.iter().collect();
    providers.providers.clone_from(&serving_catalog.providers);
    providers.inherit_aliases(&aliases);
    let accounts = PickerAccounts {
        credentials,
        config,
        providers,
    };
    let priced_per_token = policy.pay_per_token == Some(true);
    let mut models = Vec::new();
    'models: for ((provider, model), rows) in group_models(&facts) {
        if provider.is_empty() || provider.contains(['/', ':']) || model.is_empty() {
            continue;
        }
        let capacity_id = striatum_core::CapacityId::from_parts(provider, model);
        let capacity = capacity_id.legacy_capacity_key();
        if capacity.chars().any(char::is_whitespace) || rows.iter().any(|row| row.decommissioned) {
            continue;
        }
        let borrowed = aliases.contains_key(provider);
        let mut by_variant = BTreeMap::new();
        for &fact in &rows {
            by_variant.entry(fact.variant.as_deref()).or_insert(fact);
        }
        let default_fact = by_variant.get(&None).copied().unwrap_or(rows[0]);
        let published = variant_policy::published(reasoning, &aliases, provider, model);
        let mut variants = supported_variants(published, &rows);
        variants.sort_unstable();
        variants.dedup();
        let mut choices = Vec::new();
        let mut model_billing = None;
        for variant in
            std::iter::once(None).chain(variants.iter().map(|value| Some(value.as_str())))
        {
            let fact = by_variant.get(&variant).copied().unwrap_or(default_fact);
            let id = striatum_core::RouteId::with_capacity(capacity_id, variant);
            let route = id.legacy_route_key();
            if !pickable_fact(fact, classifier) || !config.route_allowed(consumer, &route, true) {
                continue;
            }
            let value = match variant {
                None => capacity.clone(),
                Some(variant) => {
                    let value = id.legacy_pin();
                    // A pin has to round-trip through the settings parser. Check
                    // its literal model spelling, including the effort suffix,
                    // before offering it as an effort on the shorter model.
                    let literal = striatum_core::CapacityId::from_legacy_key(&value)
                        .expect("a formatted pin includes its provider");
                    if exact_ids
                        .contains(&literal as &dyn striatum_core::model_identity::CapacityLookup)
                        || catalog.model(&value).is_some()
                        || value.chars().any(char::is_whitespace)
                        || !RouteRef::parse_pin(&value).is_some_and(|pin| {
                            pin.provider == provider
                                && pin.model == model
                                && pin.variant.as_deref() == Some(variant)
                        })
                    {
                        continue;
                    }
                    value
                }
            };
            let mut served = false;
            for runner in &runners {
                if !registry.runs(runner, id) {
                    continue;
                }
                let Some(runner) = registry.get(runner) else {
                    continue;
                };
                let billing = if runner.keyless(id) {
                    ServingBilling::Keyless
                } else {
                    let rows = accounts.reachable_credentials(runner, fact);
                    let class = accounts.class(&rows, fact, borrowed, priced_per_token);
                    if !class.rows.iter().any(|row| row.condition.is_none()) {
                        continue;
                    }
                    ServingBilling::Account(if class.subscription {
                        Billing::Subscription
                    } else {
                        Billing::PayPerToken
                    })
                };
                if model_billing
                    .replace(billing)
                    .is_some_and(|prior| prior != billing)
                {
                    continue 'models;
                }
                served = true;
            }
            if served {
                // Exact IDs are grouped once. A suffix can neither equal any
                // exact ID nor split back into a different emitted choice.
                choices.push(LadderChoice {
                    value,
                    variant: variant.map(str::to_owned),
                });
            }
        }
        if let Some(billing) = model_billing {
            models.push(LadderModel {
                provider,
                model,
                billing: billing.account(),
                choices,
            });
        }
    }
    Ok(json!(LadderInventory { models }))
}
