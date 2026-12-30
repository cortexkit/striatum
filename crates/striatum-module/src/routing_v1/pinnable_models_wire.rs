//! Wire request and reply for `route.pinnable_models`.

use cortexkit_role_routing::{
    errors::Refusal,
    pinnable_models::{
        parse_pinnable_models_request, Billing, PinnableCause, PinnableModel, PinnableModelsAnswer,
    },
};
use serde_json::Value;
use striatum_core::billing::RouteBilling;

use super::{
    pinnable_models::{self, Request},
    row_details::{Disposition, Row},
    store_refusal, Caller, Deps,
};

#[cfg(test)]
#[path = "pinnable_models_wire_tests.rs"]
mod tests;

pub(super) async fn list(
    params: &Value,
    caller: &Caller,
    deps: &Deps<'_>,
) -> Result<Value, Refusal> {
    let request = parse_pinnable_models_request(params)?;
    let page = pinnable_models::search(
        Request {
            consumer: &request.consumer,
            query: request.query.as_deref().unwrap_or_default(),
            limit: request.limit,
            cursor: request.cursor.as_deref(),
        },
        caller,
        deps,
    )
    .await?;

    let mut answer = PinnableModelsAnswer::new(page.catalog_version, request.consumer);
    answer.models = page.rows.into_iter().map(model).collect();
    answer.next_cursor = page.next_cursor;
    serde_json::to_value(answer).map_err(store_refusal)
}

fn model(row: Row) -> PinnableModel {
    let mut model = PinnableModel::new(
        row.id.provider(),
        row.id.model(),
        matches!(&row.disposition, Disposition::Usable { .. }),
    );
    model.display_name = row.display_name;
    match row.disposition {
        Disposition::Usable {
            billing,
            variants,
            default_variant,
            service_tiers,
        } => {
            model.billing = wire_billing(billing);
            model.variants = variants;
            model.default_variant = default_variant;
            model.service_tiers = service_tiers
                .into_iter()
                .map(|tier| tier.as_str().to_owned())
                .collect();
        }
        Disposition::Blocked { billing, cause } => {
            model.billing = billing.and_then(wire_billing);
            model.cause = Some(PinnableCause::new(cause.code, cause.detail));
        }
    }
    model
}

fn wire_billing(billing: RouteBilling) -> Option<Billing> {
    match billing {
        RouteBilling::Subscription => Some(Billing::Subscription),
        RouteBilling::PayPerToken => Some(Billing::PerToken),
        // The wire's closed billing set cannot describe a free route.
        RouteBilling::Free => None,
    }
}
