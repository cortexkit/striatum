//! Pin-eligible media engines with catalog facts, without quality ranking.

use std::collections::BTreeMap;

use cortexkit_role_routing::{
    errors::Refusal,
    media_choices::{parse_media_choices_request, MediaBilling},
    select::is_route_key,
};
use serde::Serialize;
use serde_json::Value;

use super::{consumers, engines, operator_config, store_refusal, Caller, Deps};
use crate::fusiform_catalog::JsonObject;

// Borrow the stored objects until serialization creates the reply. The contract's
// decoded answer owns these maps for the caller.
#[derive(Serialize)]
struct Choice<'a> {
    provider: &'a str,
    model: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    name: Option<&'a str>,
    local: bool,
    billing: MediaBilling,
    prices: &'a JsonObject,
    facts: &'a JsonObject,
}

pub(super) fn list(params: &Value, caller: &Caller, deps: &Deps<'_>) -> Result<Value, Refusal> {
    let request = parse_media_choices_request(params)?;
    let config = operator_config(deps);
    let consumers = consumers::effective(&config);
    consumers.admit(&request.consumer, caller)?;

    let defaults = consumers.defaults_for(&request.consumer);
    // The catalog uses different names for speech and transcription. Music
    // cannot be listed until route.select can serve a pin for that kind.
    let kind = match request.kind.as_str() {
        "image" => Some("image"),
        "video" => Some("video"),
        "speech" => Some("synthesize"),
        "transcription" => Some("transcribe"),
        _ => None,
    }
    .filter(|kind| {
        consumers::kind::resolve(defaults.kind.as_ref().map(|kind| kind.as_str()), Some(kind))
            .is_ok()
    });
    let (catalog, retirements, joined) = {
        let credentials = deps.broca_credentials.lock().map_err(store_refusal)?;
        (
            credentials.catalog_snapshot.clone(),
            credentials.catalog_retirements.clone(),
            kind.map(|_| consumers::media_routes(&credentials)),
        )
    };
    let catalog_version = catalog.as_ref().map_or_else(
        || "unavailable".into(),
        |catalog| catalog.version().to_string(),
    );
    let answer = |engines: Vec<Choice<'_>>| {
        Ok(serde_json::json!({
            "catalog_version": catalog_version,
            "consumer": request.consumer,
            "kind": request.kind,
            "engines": engines,
        }))
    };
    let Some((joined, routes)) = joined.as_ref().zip(kind).and_then(|(joined, kind)| {
        joined
            .by_kind
            .get(kind)
            .map(|media| (joined, &media.routes))
    }) else {
        return answer(Vec::new());
    };

    let now = engines::now(deps);
    let sweep = crate::account_selection::Sweep::capture(deps.store).map_err(store_refusal)?;
    let inputs = crate::select::prepare_selection_inputs(
        deps.quota_cache,
        deps.store,
        &config,
        Some(&sweep),
        joined,
    )
    .map_err(store_refusal)?;
    let mut accounts = None;
    let empty = JsonObject::new(&Default::default());
    let mut choices = BTreeMap::new();
    for route in routes {
        if !consumers.runs_on(&request.consumer, &route.module) {
            continue;
        }
        let engine = &route.engine;
        let provider = engine.provider.as_str();
        let model = engine.model.as_str();
        if choices.contains_key(&(provider, model)) {
            continue;
        }
        let route_id = striatum_core::RouteId::from_parts(provider, model, None);
        let key = route_id.capacity().legacy_capacity_key();
        if !is_route_key(&key) || !config.media_route_allowed(&request.consumer, &key, true) {
            continue;
        }
        let catalog_provider = joined.catalog_provider(provider);
        let catalog_key = striatum_core::make_capacity_key(catalog_provider, model);
        if retirements.contains(provider, model)
            || retirements.contains(catalog_provider, model)
            || catalog.as_ref().is_some_and(|snapshot| {
                [&key, &catalog_key].iter().any(|key| {
                    snapshot.is_decommissioned(key)
                        || snapshot
                            .model(key)
                            .is_some_and(|row| !row.present || row.mode_of.is_some())
                })
            })
            || inputs.facts.iter().any(|fact| {
                (fact.decommissioned || fact.mode_of.is_some())
                    && (fact.provider_id == provider || fact.provider_id == catalog_provider)
                    && fact.model_id == model
            })
        {
            continue;
        }
        let billing = if engine.local {
            MediaBilling::Free
        } else {
            if inputs.snapshot.route_state(route_id).is_some_and(|state| {
                [
                    state.cooldown_until,
                    state.quota_exhausted_until,
                    state.provider_reset_until,
                    state.failure_backoff_until,
                ]
                .into_iter()
                .flatten()
                .any(|until| until > now as f64)
                    || state.credential_refusal.is_some()
            }) {
                continue;
            }
            // Check the same account eligibility as a pin, but keep any
            // evidence repairs on the private copy because this is a query.
            let accounts = match &mut accounts {
                Some(accounts) => accounts,
                empty => empty.insert(
                    crate::account_selection::ClassContext::read_for_sweep(
                        deps.store,
                        deps.broca_credentials,
                        config.clone(),
                        crate::ACCOUNT_QUOTA.get(),
                        &inputs.catalog_snapshot,
                        now as i64,
                        Some(&sweep),
                    )
                    .map_err(store_refusal)?,
                ),
            };
            if !accounts
                .engine_has_eligible_credential(provider, model)
                .map_err(store_refusal)?
            {
                continue;
            }
            // Routing admits metered media API keys, not subscription accounts.
            MediaBilling::PerUse
        };
        let fields = catalog
            .as_ref()
            .and_then(|snapshot| snapshot.media_choice_facts(&catalog_key));
        choices.insert(
            (provider, model),
            Choice {
                provider,
                model,
                name: fields.and_then(|row| row.name.as_deref()),
                local: engine.local,
                billing,
                prices: fields.map_or(&empty, |row| &row.prices),
                facts: fields.map_or(&empty, |row| &row.facts),
            },
        );
    }
    answer(choices.into_values().collect())
}
