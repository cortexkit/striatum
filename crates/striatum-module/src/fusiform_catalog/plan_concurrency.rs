use std::collections::BTreeMap;

use serde_json::Value;

#[derive(Clone, Debug, Default)]
pub(crate) struct PlanConcurrencyCatalog {
    caps: BTreeMap<(String, String), crate::concurrency_caps::EffectiveCap>,
    per_model: BTreeMap<(String, String), BTreeMap<String, u64>>,
    pub(crate) warnings: Vec<String>,
}

impl PlanConcurrencyCatalog {
    pub(crate) fn load(prices: &Value, now: i64) -> Self {
        use crate::concurrency_caps::{CapScope, EffectiveCap};
        let mut out = Self::default();
        let mut plans: BTreeMap<(&str, &str), Vec<&Value>> = BTreeMap::new();
        for row in prices["prices"].as_array().into_iter().flatten() {
            if let (Some(provider), Some(tier)) =
                (row["provider_id"].as_str(), row["tier"].as_str())
            {
                plans.entry((provider, tier)).or_default().push(row);
            }
        }
        for ((provider, tier), rows) in plans {
            let warning = if rows.len() != 1 {
                Some("multiple plan rows match; concurrency cap ignored")
            } else if rows[0].get("concurrency").is_none_or(Value::is_null) {
                None
            } else {
                let value = &rows[0]["concurrency"];
                let limit = value["limit"].as_u64().filter(|n| *n > 0);
                let scope = match value["scope"].as_str() {
                    Some("account") => Some(CapScope::Account),
                    Some("account_model") => Some(CapScope::AccountModel),
                    _ => None,
                };
                if let (Some(limit), Some(scope)) = (limit, scope) {
                    out.caps.insert(
                        (provider.to_owned(), tier.to_owned()),
                        EffectiveCap {
                            limit: Some(limit),
                            scope,
                        },
                    );
                    if scope == CapScope::AccountModel {
                        let models = value["per_model"]
                            .as_object()
                            .into_iter()
                            .flatten()
                            .filter_map(|(key, value)| {
                                value.as_u64().filter(|n| *n > 0).map(|n| (key.clone(), n))
                            })
                            .collect();
                        out.per_model
                            .insert((provider.to_owned(), tier.to_owned()), models);
                    }
                    value["review_by_ms"]
                        .as_i64()
                        .filter(|review| *review < now)
                        .map(|_| "concurrency cap due for review; still applied")
                } else {
                    Some("invalid concurrency limit or scope; cap ignored")
                }
            };
            if let Some(reason) = warning {
                let message = format!("{provider}/{tier}: {reason}");
                out.warnings.push(message);
            }
        }
        out
    }

    pub(crate) fn cap(
        &self,
        provider: &str,
        tier: &str,
    ) -> Option<crate::concurrency_caps::EffectiveCap> {
        self.caps
            .get(&(provider.to_owned(), tier.to_owned()))
            .copied()
    }

    pub(crate) fn model_caps(&self, provider: &str, tier: &str) -> Option<&BTreeMap<String, u64>> {
        self.per_model.get(&(provider.to_owned(), tier.to_owned()))
    }
}
