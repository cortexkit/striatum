use super::*;
use serde_json::json;

fn recorded_cause() -> Value {
    let bytes = include_bytes!("../../../fixtures/store-damaged-v1.1/request-refused.json");
    serde_json::from_slice::<Value>(bytes).unwrap()["detail"]["causes"][0].clone()
}

#[test]
fn tracker_damage_causes_drop_malformed_items_and_unrelated_details() {
    let valid = recorded_cause();
    let mut invalid = valid.clone();
    invalid["module"] = json!(17);
    let mut invalid_value = valid.clone();
    invalid_value["values"]["module"] = json!({"id":"a\nb"});
    let detail = json!({"causes":[null, invalid, valid, invalid_value], "retry_at_ms":12});
    assert_eq!(causes("store_damaged", Some(&detail)), Some(json!([valid])));
    assert_eq!(causes("internal", Some(&detail)), None);
    assert_eq!(
        causes("store_damaged", Some(&json!({"causes":"bad"}))),
        None
    );
}

#[test]
fn tracker_damage_causes_have_count_and_byte_bounds() {
    let cause = recorded_cause();
    let detail = json!({"causes": vec![cause.clone(); MAX_CAUSES + 1]});
    assert_eq!(
        causes("store_damaged", Some(&detail)),
        Some(json!(vec![cause.clone(); MAX_CAUSES]))
    );
    let mut large = cause.clone();
    large["future_member"] = json!("X".repeat(MAX_ENCODED_CAUSE_BYTES));
    let detail = json!({"causes":[cause, large]});
    assert_eq!(causes("store_damaged", Some(&detail)), Some(json!([cause])));
}
