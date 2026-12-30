use super::*;
use crate::broca_credentials::BrocaCredentials;
use serde_json::{json, Value};

const ROUTE: &str = "fixture-provider/fixture-model";
const PROVIDER: &str = "fixture-provider";
const METHOD: &str = "chatgpt";
const START: i64 = 1_798_790_400_000; // 2027-01-01 08:00 UTC
const END: i64 = START + 60_000;

fn rule() -> Value {
    json!({"provider_id":PROVIDER,"auth_method":METHOD,"basis":"list_price",
        "established_at_ms":START,"until_ms":END,
        "source":{"ref":"fixture","quote":"Uses list prices."}})
}

fn publish(credentials: &mut BrocaCredentials, rule: Value) {
    credentials
        .publish_plan_prices(&json!({"rates_version":1,"prices":[],"credit_billing":[rule]}));
}

fn catalog(mut row: Value) -> std::sync::Arc<CatalogSnapshot> {
    row["existence"] = json!("present");
    super::super::decode_catalog_get(
        &serde_json::to_vec(&json!({"catalog_version":1,"resolved_at_ms":START - 1,
            "models":{(ROUTE):row}}))
        .unwrap(),
    )
    .unwrap()
}

fn price(units: u64) -> Value {
    json!({"state":"priced","currency":"USD","units":units,"exponent":0})
}

#[test]
fn paid_extra_rules_activate_and_expire_without_refresh() {
    let mut credentials = BrocaCredentials::default();
    let catalog = catalog(json!({"rate.input":price(2),"rate.output":price(4)}));
    publish(&mut credentials, rule());
    let at = |credentials: &BrocaCredentials, method, ms| {
        step_rates(
            &credentials.credit_billing,
            &catalog,
            ROUTE,
            method,
            None,
            100,
            ms,
        )
    };
    assert_eq!(at(&credentials, METHOD, START - 1), None);
    assert_eq!(at(&credentials, METHOD, START), Some((2.0, 4.0)));
    assert_eq!(at(&credentials, METHOD, END - 1), Some((2.0, 4.0)));
    assert_eq!(at(&credentials, METHOD, END), None);
    assert_eq!(at(&credentials, "oauth", START), None);
    let next = |ms| next_boundary(&credentials.credit_billing, ROUTE, METHOD, ms);
    assert_eq!(next(START - 1), Some(START));
    assert_eq!(next(START), Some(END));
    assert_eq!(next(END), None);
    credentials.publish_plan_prices(&json!({"rates_version":1,"prices":[]}));
    assert_eq!(at(&credentials, METHOD, START), None);
}

#[test]
fn paid_extra_rates_require_the_exact_level_and_apply_the_context_rule() {
    let mut credentials = BrocaCredentials::default();
    let catalog = catalog(json!({
        "rate.input":price(2),"rate.output":price(4),
        "rate.input.mode.fast":price(3),"rate.output.mode.fast":price(6),
        "rate.input.above_context.100.mode.fast":price(8),
        "rate.output.above_context.100":price(12)
    }));
    let at = |credentials: &BrocaCredentials, tier, tokens| {
        step_rates(
            &credentials.credit_billing,
            &catalog,
            ROUTE,
            METHOD,
            tier,
            tokens,
            START,
        )
    };
    publish(&mut credentials, rule());
    assert_eq!(at(&credentials, Some("fast"), 100), Some((3.0, 6.0)));
    // The crossed output band has a Standard price, but no Fast price.
    assert_eq!(at(&credentials, Some("fast"), 101), None);
    let mut base = rule();
    base["above_context"] = json!("base");
    publish(&mut credentials, base);
    assert_eq!(at(&credentials, Some("fast"), 101), Some((3.0, 6.0)));
    assert_eq!(at(&credentials, Some("ultrafast"), 101), None);
}

#[test]
fn paid_extra_aliases_resolve_before_picking_the_level_and_band() {
    let mut credentials = BrocaCredentials::default();
    let catalog = catalog(json!({
        "rate.input":{"state":"billed_as","key":"rate.reasoning"},
        "rate.output":price(4),"rate.output.above_context.100.mode.fast":price(12)
    }));
    let mut aliased = rule();
    aliased["billed_as"] = json!({"rate.reasoning":"rate.output"});
    publish(&mut credentials, aliased);
    assert_eq!(
        step_rates(
            &credentials.credit_billing,
            &catalog,
            ROUTE,
            METHOD,
            Some("fast"),
            101,
            START
        ),
        Some((12.0, 12.0))
    );

    let mut cycle = rule();
    cycle["billed_as"] = json!({"rate.reasoning":"rate.output","rate.output":"rate.reasoning"});
    publish(&mut credentials, cycle);
    assert_eq!(
        step_rates(
            &credentials.credit_billing,
            &catalog,
            ROUTE,
            METHOD,
            Some("fast"),
            101,
            START
        ),
        None
    );
}

#[test]
fn paid_extra_price_is_unknown_for_invalid_or_unknown_rules_and_row_cycles() {
    let mut credentials = BrocaCredentials::default();
    let valid_catalog = catalog(json!({"rate.input":price(2),"rate.output":price(4)}));
    for (field, invalid) in [
        ("basis", json!("future_basis")),
        ("above_context", json!("future_policy")),
        ("established_at_ms", Value::Null),
    ] {
        let mut malformed = rule();
        malformed[field] = invalid;
        publish(&mut credentials, malformed);
        assert_eq!(
            step_rates(
                &credentials.credit_billing,
                &valid_catalog,
                ROUTE,
                METHOD,
                None,
                100,
                START
            ),
            None,
            "{field}"
        );
    }
    let cyclic = catalog(json!({
        "rate.input":{"state":"billed_as","key":"rate.reasoning"},
        "rate.reasoning":{"state":"billed_as","key":"rate.input"},
        "rate.output":price(4)
    }));
    publish(&mut credentials, rule());
    assert_eq!(
        step_rates(
            &credentials.credit_billing,
            &cyclic,
            ROUTE,
            METHOD,
            None,
            100,
            START
        ),
        None
    );
}
