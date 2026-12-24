use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    sync::{Arc, Mutex},
};

use serde::Deserialize;
use serde_json::Value;
use striatum_core::BillingRate;

use super::{error, rate_map::RateMap, FusiformCatalogError};
use crate::shared::Shared;

/// Fusiform `RateValue`, tagged by `state` (fusiform-core lib.rs): `priced`
/// carries an amount (currency/units/exponent), `stated_zero` and `unpriced`
/// carry no amount at all. The first live catalog page decoded with a flat
/// struct that required `currency` and failed on the first non-priced rate
/// (`missing field currency`), so the whole catalog failed to load; this shape
/// is the producer's, not a guess.
#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub(super) enum CatalogRate {
    Priced {
        currency: String,
        exponent: u32,
        units: i64,
    },
    StatedZero,
    NotBilled,
    BilledAs {
        key: String,
    },
    Unpriced,
    #[serde(other)]
    Unknown,
}

/// What a served catalog rate yields, or why it yields no price.
///
/// A bare `None` made three different situations identical: the producer served
/// no rate at all, the producer said "unpriced", and this consumer REFUSED to
/// decode a rate it was given. Only the third is a consumer defect, and it is the
/// one that must never hide among the other two.
#[derive(Debug, Clone, PartialEq)]
pub(super) enum OutputPrice {
    /// Dollars per million tokens for the catalog field being decoded.
    Known(f64),
    /// Nothing to decode: the rate key is absent or has an explicit `unpriced`
    /// state. Checked in Fusiform's own store on 2026-09-06 for ollama-cloud: it
    /// holds existence, limits and capabilities for those models and no price
    /// records because the source catalog publishes none. These rates are
    /// genuinely absent rather than mis-decoded.
    NotPublished,
    /// A rate WAS served and this consumer declined it: a currency it cannot
    /// convert, a negative amount, or an exponent outside the range it can scale.
    /// Silently dropping these would read exactly like "no price published".
    Refused(String),
}

pub(super) fn rate_cost(rate: Option<&CatalogRate>) -> OutputPrice {
    let Some(rate) = rate else {
        return OutputPrice::NotPublished;
    };
    match rate {
        CatalogRate::Priced {
            currency,
            exponent,
            units,
        } => {
            if currency != "USD" {
                return OutputPrice::Refused(format!(
                    "rate is denominated in {currency}; this consumer converts no currency"
                ));
            }
            if *units < 0 {
                return OutputPrice::Refused(format!("rate has negative units ({units})"));
            }
            if *exponent > 18 {
                return OutputPrice::Refused(format!(
                    "rate exponent {exponent} exceeds the scale this consumer can apply"
                ));
            }
            OutputPrice::Known(*units as f64 / 10_f64.powi(*exponent as i32))
        }
        // A stated zero is a real price of zero; whether zero is "free" is
        // routing policy downstream, and it must not read as absent.
        CatalogRate::StatedZero | CatalogRate::NotBilled => OutputPrice::Known(0.0),
        CatalogRate::Unpriced | CatalogRate::BilledAs { .. } | CatalogRate::Unknown => {
            OutputPrice::NotPublished
        }
    }
}

/// Report one refusal per model and rate field per process. A refusal persists
/// across every poll while the upstream keeps publishing that rate, so logging it
/// per cycle would bury it; logging it never is how it stayed invisible.
fn report_refused_rate_once(served_key: &str, catalog_key: &str, detail: &str) {
    report_once(format!(
        "[striatum] fusiform served {catalog_key} for {served_key} but this consumer refused it ({detail}); that rate stays absent"
    ));
}

/// Write a line to the log the first time this process has it to say.
pub(super) fn report_once(line: String) {
    static REPORTED: std::sync::OnceLock<Mutex<std::collections::BTreeSet<String>>> =
        std::sync::OnceLock::new();
    let reported = REPORTED.get_or_init(|| Mutex::new(std::collections::BTreeSet::new()));
    let Ok(mut reported) = reported.lock() else {
        return;
    };
    if !reported.contains(&line) {
        eprintln!("{line}");
        reported.insert(line);
    }
}

pub(super) fn decoded_rate(
    served_key: &str,
    catalog_key: &str,
    rate: Option<&CatalogRate>,
) -> Option<f64> {
    match rate_cost(rate) {
        OutputPrice::Known(cost) => Some(cost),
        OutputPrice::NotPublished => None,
        OutputPrice::Refused(detail) => {
            report_refused_rate_once(served_key, catalog_key, &detail);
            None
        }
    }
}

pub(super) fn cost_tier(cost_per_mtok_out: Option<f64>) -> Option<f64> {
    let cost = cost_per_mtok_out?;
    Some(if cost <= 0.5 {
        0.0
    } else if cost <= 3.0 {
        1.0
    } else if cost <= 5.0 {
        2.0
    } else if cost <= 15.0 {
        3.0
    } else if cost <= 30.0 {
        4.0
    } else if cost <= 75.0 {
        5.0
    } else {
        6.0
    })
}

/// Only absent or explicitly unknown quantity rules permit billing the measured
/// quantity unchanged. Preserve other kinds so callers can leave the route
/// unpriced rather than silently ignore a possible quantum or floor.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum RateQuantityKind {
    Unspecified,
    Unrecognised(Value),
}

impl RateQuantityKind {
    fn decode(value: Option<&Value>) -> Self {
        match value {
            None => Self::Unspecified,
            Some(value) if value.get("kind").and_then(Value::as_str) == Some("unknown") => {
                Self::Unspecified
            }
            Some(value) => Self::Unrecognised(value.get("kind").unwrap_or(value).clone()),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct MediaRate {
    pub(crate) state: Option<String>,
    /// USD for one unit, not the served amount for `per` units. Token rates have
    /// no request-unit conversion and deliberately carry no unit price here.
    pub(crate) unit_price: Option<f64>,
    pub(crate) per: Option<u64>,
    pub(crate) increment: RateQuantityKind,
    pub(crate) minimum_quantity: RateQuantityKind,
    pub(crate) minimum: Option<u64>,
}

impl MediaRate {
    pub(super) fn decode(model: &str, key: &str, value: &Value) -> Self {
        let per = value
            .get("per")
            .and_then(Value::as_u64)
            .filter(|per| *per > 0);
        let unit_price = key
            .strip_prefix("rate.")
            .and_then(|key| key.split_once('.'))
            .filter(|(role, unit)| !role.is_empty() && unit.starts_with("per_"))
            .and_then(|_| per)
            .and_then(|per| {
                let rate = serde_json::from_value::<CatalogRate>(value.clone()).ok()?;
                decoded_rate(model, key, Some(&rate)).map(|amount| amount / per as f64)
            });
        Self {
            state: value
                .get("state")
                .and_then(Value::as_str)
                .map(str::to_owned),
            unit_price,
            per,
            increment: RateQuantityKind::decode(value.get("increment")),
            minimum_quantity: RateQuantityKind::decode(value.get("minimum_quantity")),
            minimum: match value["minimum_quantity"]["kind"].as_str() {
                Some("none") => Some(0),
                Some("minimum") => value["minimum_quantity"]["quantity"].as_u64(),
                _ => None,
            },
        }
    }
}

/// A model's rates by fact key, as media pricing reads them.
pub(super) type MediaRates = BTreeMap<String, MediaRate>;

/// One allocation for each distinct list of token rates. A token rate has no
/// request-unit price, so its `MediaRate` says only its state, and thousands of
/// chat models decode to the same few lists.
#[derive(Default)]
pub(super) struct TokenRateLists(HashMap<String, Arc<MediaRates>>);

impl TokenRateLists {
    pub(super) fn share(&mut self, rates: &mut Arc<MediaRates>) {
        let mut signature = String::new();
        for (key, rate) in rates.iter() {
            let MediaRate {
                state,
                unit_price: None,
                per: None,
                increment: RateQuantityKind::Unspecified,
                minimum_quantity: RateQuantityKind::Unspecified,
                minimum: None,
            } = rate
            else {
                return;
            };
            signature.push_str(key);
            signature.push('\u{1e}');
            if let Some(state) = state {
                signature.push_str(state);
                signature.push('\u{1f}');
            }
            signature.push('\u{1e}');
        }
        match self.0.entry(signature) {
            std::collections::hash_map::Entry::Occupied(shared) => {
                *rates = Arc::clone(shared.get());
            }
            std::collections::hash_map::Entry::Vacant(slot) => {
                slot.insert(Arc::clone(rates));
            }
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq)]
pub(super) struct AudioInputPrice {
    pub(super) per_second: Option<(f64, u64)>,
    pub(super) per_million_tokens: Option<f64>,
    pub(super) tokens_per_second: Option<f64>,
}

impl AudioInputPrice {
    pub(super) fn decode(model: &str, entry: &Value) -> Self {
        let decode = |key: &str| {
            let value = entry.get(key)?;
            let rate: CatalogRate = serde_json::from_value(value.clone()).ok()?;
            decoded_rate(model, key, Some(&rate))
        };
        Self {
            per_second: entry["rate.input_audio.per_second"]["per"]
                .as_u64()
                .filter(|per| *per > 0)
                .and_then(|per| decode("rate.input_audio.per_second").map(|rate| (rate, per))),
            per_million_tokens: entry
                .get("rate.input_audio")
                .filter(|rate| rate.get("per").is_none())
                .and_then(|_| decode("rate.input_audio")),
            tokens_per_second: entry["limit.audio_tokens_per_second"]
                .as_f64()
                .filter(|value| value.is_finite() && *value > 0.0),
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq)]
pub(super) struct ModelRates {
    pub(super) rates: RateMap,
    pub(super) inherited: BTreeSet<String>,
}

/// The basket rates of every model on a billing-plane page. A rate that can't
/// be decoded is unknown and logged once. Refusing the page for it would stop
/// the whole catalog refresh, because the refresh ends at the first page that
/// fails, and a new installation would never get a model list.
pub(super) fn model_rates(
    models: &Value,
) -> Result<Shared<BTreeMap<String, Arc<ModelRates>>>, FusiformCatalogError> {
    models
        .as_object()
        .ok_or_else(|| error("catalog models must be an object"))?
        .iter()
        .map(|(model, facts)| {
            rates_or(model, facts, |key, reason| {
                report_refused_rate_once(model, key, &reason);
                Ok(CatalogRate::Unpriced)
            })
            .map(|rates| (model.clone(), Arc::new(rates)))
            .map_err(|reason| error(format!("model {model}: {reason}")))
        })
        .collect()
}

/// The basket rates of one model in the whole-catalog read. A rate that cannot
/// be decoded makes the whole entry unreadable instead of quietly dropping that
/// one rate, because that read keeps the entry's earlier rates.
pub(super) fn entry_rates(model: &str, facts: &Value) -> Result<ModelRates, String> {
    rates_or(model, facts, |key, reason| Err(format!("{key}: {reason}")))
}

/// Decode one model's basket rates; `undecodable` says what stands in for a rate
/// that can't be read.
fn rates_or(
    model: &str,
    facts: &Value,
    undecodable: impl Fn(&str, String) -> Result<CatalogRate, String>,
) -> Result<ModelRates, String> {
    let mut rates = Vec::new();
    let mut inherited = BTreeSet::new();
    for (key, value) in facts
        .as_object()
        .ok_or_else(|| "model facts are not an object".to_string())?
    {
        // Mode rates establish service-tier prices. Lifetime rates must also
        // survive in memory so settlement never substitutes a different TTL.
        if !striatum_core::BasketDimension::ALL
            .into_iter()
            .any(|dimension| {
                key == dimension.fact_key()
                    || key
                        .strip_prefix(dimension.fact_key())
                        .is_some_and(|suffix| {
                            suffix.starts_with(".above_context.")
                                || suffix.starts_with(".mode.")
                                || (dimension == striatum_core::BasketDimension::CacheWrite
                                    && suffix.starts_with(".ttl."))
                        })
            })
        {
            continue;
        }
        let served = CatalogRate::deserialize(value)
            .or_else(|reason| undecodable(key, reason.to_string()))?;
        let rate = match &served {
            CatalogRate::BilledAs { key } => BillingRate::BilledAs { key: key.clone() },
            CatalogRate::NotBilled => BillingRate::NotBilled,
            _ => match decoded_rate(model, key, Some(&served)) {
                Some(rate) => BillingRate::Priced { rate },
                None => BillingRate::Unpriced,
            },
        };
        rates.push((key.clone(), rate));
        if value.get("inherited_from").is_some_and(Value::is_object) {
            inherited.insert(key.clone());
        }
    }
    Ok(ModelRates {
        rates: rates.into_iter().collect(),
        inherited,
    })
}
