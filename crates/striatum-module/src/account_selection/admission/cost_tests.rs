use super::*;
use serde_json::json;
use striatum_store::COST_RESTRICTION_MEMBER;

#[test]
fn pin_namespace_accepts_only_complete_minted_restricted_ids() {
    assert_eq!(pin_rule(&mint_pin(None)).unwrap(), None);
    assert!(mint_pin(None).starts_with("pin_"));
    let rule = Some(CostRestriction::NothingExtra);
    let id = mint_pin(rule);
    assert_eq!(pin_rule(&id).unwrap(), rule);
    for suffix in [
        "",
        "pin_123",
        "pin_ABCDEF0123456789ABCDEF01",
        "pin_zzzzzzzzzzzzzzzzzzzzzzzz",
    ] {
        assert!(pin_rule(&format!("{RESTRICTED_PIN_PREFIX}{suffix}")).is_err());
    }
}

#[test]
fn admission_fact_agrees_with_its_pin_and_only_absence_is_ordinary() {
    let ordinary = mint_pin(None);
    let restricted = mint_pin(Some(CostRestriction::NothingExtra));
    let fact = CostFact::inherited("fixture-selection", CostRestriction::NothingExtra);
    let record = json!({COST_RESTRICTION_MEMBER: fact}).to_string();
    assert_eq!(recorded_fact(&record, &restricted).unwrap(), Some(fact));
    assert_eq!(recorded_fact("{}", &ordinary).unwrap(), None);
    assert!(recorded_fact(&record, &ordinary).is_err());
    assert!(recorded_fact("{}", &restricted).is_err());
    for invalid in [
        Value::Null,
        json!({}),
        json!("nothing_extra"),
        json!(["nothing_extra", {"kind":"cost"}]),
        json!({"rule":"unknown","source":{"kind":"cost"}}),
        json!({"rule":"nothing_extra","source":{"kind":"decision"}}),
        json!({"rule":"nothing_extra","source":null}),
    ] {
        let body = json!({COST_RESTRICTION_MEMBER: invalid}).to_string();
        assert!(recorded_fact(&body, &ordinary).is_err(), "{body}");
        assert!(recorded_fact(&body, &restricted).is_err(), "{body}");
    }
}

#[test]
fn explicit_cost_alone_changes_the_existing_identity() {
    let parse = |cost: Option<Value>| {
        let mut raw = json!({"provider":"fixture", "model":"fixture-model", "admission_id":"fixture-admission",
            "conversation_key":"fixture-turn", "caller":{"runner":"fixture-runner"}});
        if let Some(value) = cost {
            raw["cost"] = value;
        }
        let mut parsed: super::super::AccountForParams =
            serde_json::from_value(raw.clone()).unwrap();
        parsed.explicit_cost = caller_cost(&raw, &[COST_NOTHING_EXTRA]).unwrap();
        super::super::fingerprint(&parsed)
    };
    assert_eq!(parse(None), parse(Some(Value::Null)));
    assert_ne!(parse(None), parse(Some(json!("nothing_extra"))));
}
