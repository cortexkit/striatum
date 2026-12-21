use super::*;
use cortexkit_role_routing::select::{Requirements, RouteRef};

use crate::config_policy::ConsumerPolicy;
use crate::routing_v1::runners::{Registry, RunnerPolicies};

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
    policy: &ConsumerPolicy,
) -> Result<serde_json::Value, ErrorBody> {
    let catalog = ready_catalog(credentials)?;
    let serving_catalog = store.get_selection_catalog().map_err(store_error)?;
    let reasoning = serving_catalog.reasoning.as_deref().ok_or_else(not_ready)?;
    let (mut facts, aliases) = picker_facts(&serving_catalog.facts, credentials);
    // Keep exact identities from before any picker filters, including alias and
    // mode rows. The pin parser prefers them over a generated variant suffix.
    let exact_ids: HashSet<_> = facts
        .iter()
        .map(|fact| format!("{}/{}", fact.provider_id, fact.model_id))
        .collect();
    facts.retain(|fact| fact.mode_of.is_none());
    config.apply(&mut facts);
    let now = now_ms();
    crate::account_state::published(store, now as i64)
        .map_err(store_error)?
        .overlay_model_retirements(&mut facts);

    let classifier = crate::config_policy::consumer_matches("broca.classifier", consumer);
    let registry = if classifier {
        // This inventory describes Broca's registered classifier consumer; it
        // does not attest that the reader can select on Broca's behalf.
        Registry::classifier_for_consumer(
            crate::legacy_wire::BROCA,
            config,
            policy,
            credentials,
            &facts,
            now,
        )
    } else {
        Registry::build_for_task(
            RunnerPolicies::for_consumer(config, policy),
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
        let capacity = format!("{provider}/{model}");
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
            let route = striatum_core::make_route_key(provider, model, variant);
            if !pickable_fact(fact, classifier) || !config.route_allowed(consumer, &route, true) {
                continue;
            }
            let value = match variant {
                None => capacity.clone(),
                Some(variant) => {
                    let value = format!("{capacity}:{variant}");
                    // This is the suffix case of work_model_pin::parse_pin.
                    // Validate the split without scanning all facts per choice.
                    if exact_ids.contains(&value)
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
                if !registry.runs(runner, &route, &capacity) {
                    continue;
                }
                let Some(runner) = registry.get(runner) else {
                    continue;
                };
                let billing = if runner.keyless(&route, &capacity) {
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
