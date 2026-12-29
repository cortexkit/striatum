use super::*;
use cortexkit_role_routing::observe::AccountObserveRequest;
use striatum_store::{ModelRetirement, ModelRetirementReceipt};

pub(crate) fn observe(
    request: AccountObserveRequest,
    principal: &str,
    store: &SqliteRouteStateStore,
    credentials: &crate::SharedBrocaCredentials,
    now: i64,
    enabled: bool,
) -> OpReply {
    checking("account_selection_enabled");
    if !enabled {
        return OpReply::typed(
            DISABLED_CODE,
            "route.account_observe is not served: account selection is disabled in routing policy",
            json!({"code":DISABLED_CODE}),
        );
    }
    let principal = principal.to_owned();
    // The serving parser already required the report's route and code.
    let provider = request.provider.unwrap();
    let model = admitted_spelling(store, credentials, &provider, &request.model.unwrap());
    let report = ModelRetirement {
        provider,
        model,
        observed_at_ms: request
            .observed_at_ms
            .map_or(now, |at| at.min(i64::MAX as u64) as i64),
        provider_code: request.provider_code.unwrap(),
        status: request.status,
        replacement: request.replacement,
    };
    // A report racing catalog publication can still write a redundant block.
    // The catalog already rules the route out; the next apply that still marks
    // it retired (or an operator clear) removes the redundant block.
    let catalog_ended = credentials.lock().is_ok_and(|credentials| {
        credentials
            .catalog_retirements
            .contains(&report.provider, &report.model)
            || credentials
                .catalog_snapshot
                .as_ref()
                .is_some_and(|catalog| catalog.marks_deprecated(&report.provider, &report.model))
    });
    checking("observation_transaction");
    crate::account_writer::execute(store, striatum_store::AccountCommandKind::Observe, move |tx| {
        if let Some(first) = tx.model_retirement_receipt(&principal, &request.event_id)? {
            return Ok(answer(&first.observation_id, true, first.bound, json!([])));
        }
        let admission = request.admission_id.as_deref().and_then(|id| tx.open_admission_route(&principal, id));
        let bound = admission.is_some();
        let matches = admission.is_some_and(|(provider, model)| {
                provider == report.provider && model == report.model
        });
        if !matches {
            tracing::warn!(
                %principal, event_id = %request.event_id, bound,
                "ignored a model retirement report without a matching admission route"
            );
        }
        let receipt = ModelRetirementReceipt {
            observation_id: new_id("aco"),
            bound,
        };
        let attached = match request.admission_id.as_deref().filter(|_| bound) {
            Some(id) => tx.record_media_contact(&principal, id)?,
            None => false,
        };
        // The block carries only structured evidence; the receipt also covers
        // no-effect reports so their replay can never fence a new admission.
        let created = tx.record_model_retirement(&principal, &request.event_id, &receipt, (matches && !attached && !catalog_ended).then_some(&report))?;
        let effects = if created {
            json!([{"effect":"deprecated_upstream", "provider":report.provider, "model":report.model}])
        } else {
            json!([])
        };
        Ok(answer(&receipt.observation_id, false, bound, effects))
    }).unwrap_or_else(store_error)
}

/// The catalog's spelling of the reported model. The admission was made under
/// it, whatever spelling the runner uses in its requests and reports.
fn admitted_spelling(
    store: &SqliteRouteStateStore,
    credentials: &crate::SharedBrocaCredentials,
    provider: &str,
    model: &str,
) -> String {
    // Without a catalog the report still stands under the name it carries.
    let facts = store
        .get_facts_with_generation()
        .map(|catalog| catalog.facts)
        .unwrap_or_default();
    // A provider without catalog rows of its own is served by another's models.
    let targets = credentials
        .lock()
        .map(|credentials| credentials.catalog_targets(&facts))
        .unwrap_or_default();
    let catalog_provider = targets.get(provider).map_or(provider, String::as_str);
    catalog_spelling(&facts, catalog_provider, model)
}

fn answer(id: &str, duplicate: bool, bound: bool, effects: Value) -> OpReply {
    OpReply::Result(
        json!({"observation":{"id":id,"duplicate":duplicate,"bound":bound,"effects":effects}}),
    )
}
