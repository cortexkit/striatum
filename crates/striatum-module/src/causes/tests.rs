use cortexkit_causes::{Group, Started, StaticValueSpec, ValueType};
use serde_json::json;

use super::*;

#[test]
fn spending_definitions_preserve_trial_bytes() {
    let list = CauseList::new(DEFAULT_MODULE_ID)
        .with_causes(spending::DEFINITIONS.iter().map(CauseDefinition::from));
    list.check().unwrap();
    assert_eq!(
        list.to_json(),
        include_str!("../routing_v1/budget/spending-causes.json")
    );
    for definition in list.causes {
        assert!(
            registered_list().causes.contains(&definition),
            "{definition:?}"
        );
    }
}

#[test]
fn baseline_requires_explicit_null_or_a_compatible_list() {
    let code = CauseDefinition::new("fixture_wait", Group::WAIT, "Wait for the fixture.");
    let current = CauseList::new(DEFAULT_MODULE_ID).with_cause(code.clone());
    assert!(check_baseline("null\n", &current).is_ok());
    for invalid in ["", "\n", "\u{a0}null", "{}", "\"null\""] {
        assert!(check_baseline(invalid, &current)
            .unwrap_err()
            .starts_with("invalid causes-baseline.json:"));
    }

    let baseline = current.to_json();
    assert!(check_baseline(&baseline, &current).is_ok());
    let empty = CauseList::new(DEFAULT_MODULE_ID);
    assert!(check_baseline(&baseline, &empty)
        .unwrap_err()
        .contains("code \"fixture_wait\" was removed"));
    let mut changed = code.clone();
    changed.group = Group::OTHER.into();
    assert!(
        check_baseline(&baseline, &empty.clone().with_cause(changed))
            .unwrap_err()
            .contains("group of \"fixture_wait\" changed from \"wait\" to \"other\"")
    );

    let retired = empty.with_cause(code.retired());
    assert!(check_baseline(&baseline, &retired).is_ok());
    assert!(retired
        .allows(&Cause::new("fixture_wait", Group::WAIT))
        .is_err());
}

#[test]
fn attachment_preserves_existing_detail_and_requires_proof() {
    let cause = Cause::new("fixture_wait", Group::WAIT);
    let causes = merge([cause.clone()], None).unwrap();
    let detail = json!({"reason":"wait","until_ms":42,"cause":"old description"});
    let mut attached = attach_to_detail(Some(detail.clone()), Some(&causes)).unwrap();
    assert_eq!(
        attached.as_object_mut().unwrap().remove("causes"),
        Some(json!([cause]))
    );
    assert_eq!(attached, detail);
    assert_eq!(
        attach_to_detail(None, Some(&causes)),
        Some(json!({"causes":[{"code":"fixture_wait","group":"wait"}]}))
    );
    assert_eq!(attach_to_detail(None, None), None);
    assert_eq!(attach_to_detail(Some(detail.clone()), None), Some(detail));
    for non_object in [json!("old continuation detail"), json!(null), json!([])] {
        assert_eq!(
            attach_to_detail(Some(non_object.clone()), Some(&causes)),
            Some(non_object)
        );
    }
}

#[test]
fn missing_required_value_leaves_the_original_detail_alone() {
    const REQUIRED: StaticCauseDefinition =
        StaticCauseDefinition::new("fixture_wait", "wait", "Wait for the fixture.")
            .with_values(&[StaticValueSpec::new("until", ValueType::Time)]);
    let list = CauseList::new(DEFAULT_MODULE_ID).with_cause(CauseDefinition::from(&REQUIRED));
    let original = json!({"reason":"wait", "until_ms":9_007_199_254_740_992_u64});
    let missing = exact_time(original["until_ms"].as_u64().unwrap()).map(|value| ("until", value));
    let cause = defined_cause(&list, &REQUIRED, missing);
    assert!(cause.is_none());
    assert_eq!(
        attach_to_detail(Some(original.clone()), merge(cause, None).as_ref()),
        Some(original)
    );

    let maximum = exact_time(9_007_199_254_740_991).map(|value| ("until", value));
    let cause = defined_cause(&list, &REQUIRED, maximum).unwrap();
    cause.check().unwrap();
    assert_eq!(
        cause.to_json_value()["values"]["until"],
        json!(9_007_199_254_740_991_u64)
    );
}

#[test]
fn spending_entries_keep_their_canonical_bytes_and_drop_only_the_oversize_time() {
    let cases = [
        (
            Some("totals_unsynced"),
            Some("fixture-card"),
            42,
            r#"[{"code":"spending_approval_pending","group":"wait"}]"#,
        ),
        (
            Some("totals_unsynced"),
            None,
            42,
            r#"[{"code":"spending_totals_unavailable","group":"connection"}]"#,
        ),
        (
            Some("declined"),
            None,
            42,
            r#"[{"code":"spending_declined","group":"permission"}]"#,
        ),
        (
            Some("future_reason"),
            None,
            42,
            r#"[{"code":"spending_check_refused","group":"other"}]"#,
        ),
        (
            None,
            None,
            9_007_199_254_740_991_u64,
            r#"[{"code":"spending_limit","group":"limit","values":{"until":9007199254740991}}]"#,
        ),
        (
            Some("limit_reached"),
            None,
            9_007_199_254_740_992_u64,
            r#"[{"code":"spending_limit","group":"limit"}]"#,
        ),
    ];
    let _clock = crate::InjectedClock::set(1);
    for (reason, card, resets_at_ms, expected) in cases {
        let mut detail = json!({"limit":{
            "scope":"overall", "period":"day", "limit_nanos":42,
            "spent_nanos":42, "resets_at_ms":resets_at_ms
        }});
        if let Some(reason) = reason {
            detail["limit"]["reason"] = json!(reason);
        }
        if let Some(card) = card {
            detail["card_id"] = json!(card);
        }
        let entry = spending::for_limit(&serde_json::from_value(detail.clone()).unwrap()).unwrap();
        entry.check().unwrap();
        registered_list().allows(&entry).unwrap();
        let causes = merge([entry], None).unwrap();
        causes.check().unwrap();
        assert_eq!(serde_json::to_string(&causes).unwrap(), expected);

        let mut enriched = attach_to_detail(Some(detail.clone()), Some(&causes)).unwrap();
        enriched.as_object_mut().unwrap().remove("causes").unwrap();
        assert_eq!(enriched, detail);
    }
}

#[test]
fn merge_preserves_order_values_owners_and_started() {
    let first = Cause::new("keys_withheld", Group::PERMISSION)
        .with_value("category", Value::choice("project"));
    let other_category = first.clone().with_value("category", Value::choice("agent"));
    let other_owner = first.clone().with_module("fixture-owner");
    let started = first.clone().with_started(Started::YES);
    let other_group =
        Cause::new("keys_withheld", Group::WAIT).with_value("category", Value::choice("project"));
    let origin = Causes::new(vec![
        first.clone().with_module(DEFAULT_MODULE_ID),
        other_category.clone(),
        other_category.clone().with_module(DEFAULT_MODULE_ID),
        other_owner.clone(),
        started.clone(),
        other_group.clone(),
    ])
    .unwrap();

    let merged = merge(
        [first.clone(), first.clone()],
        Some((DEFAULT_MODULE_ID, origin)),
    )
    .unwrap();
    assert_eq!(
        merged.as_slice(),
        &[
            first,
            other_category.with_module(DEFAULT_MODULE_ID),
            other_owner,
            started.with_module(DEFAULT_MODULE_ID),
            other_group.with_module(DEFAULT_MODULE_ID)
        ]
    );
    merged.check().unwrap();
}

#[test]
fn merge_keeps_routing_first_and_drops_only_the_last_of_eight_origin_entries() {
    let first = Cause::new("fixture_wait", Group::WAIT);
    let origin: Vec<_> = (0..8)
        .map(|index| Cause::new(format!("fixture_{index}"), Group::NOT_FOUND))
        .collect();
    let merged = merge(
        [first.clone()],
        Some(("fixture-origin", Causes::new(origin.clone()).unwrap())),
    )
    .unwrap();
    assert_eq!(merged.len(), 8);
    assert_eq!(merged.first(), &first);
    for (kept, original) in merged.as_slice()[1..].iter().zip(&origin[..7]) {
        assert_eq!(*kept, original.clone().with_module("fixture-origin"));
    }
}

#[test]
fn merge_counts_encoded_bytes_and_does_not_skip_past_an_entry_that_will_not_fit() {
    let first = Cause::new("fixture_first", Group::WAIT);
    let last = Cause::new("fixture_last", Group::WAIT);
    let mut large = Cause::new("fixture_large", Group::INPUT);
    for index in 0..9 {
        large = large.with_value(format!("text_{index}"), Value::name("x".repeat(400)));
    }
    let encode_len = |second: &Cause| serde_json::to_vec(&[&first, second]).unwrap().len();
    let padding = 4_096 - encode_len(&large.clone().with_value("tail", Value::name("")));
    let tail = "é".repeat(padding / 2) + &"x".repeat(padding % 2);
    let exact = large.clone().with_value("tail", Value::name(tail.clone()));
    let over = large.with_value("tail", Value::name(tail + "x"));
    exact.check().unwrap();
    over.check().unwrap();
    assert_eq!(encode_len(&exact), 4_096);
    assert_eq!(encode_len(&over), 4_097);
    assert_eq!(
        merge([first.clone(), exact.clone(), last.clone()], None)
            .unwrap()
            .as_slice(),
        &[first.clone(), exact]
    );
    assert_eq!(
        merge([first.clone(), over, last], None).unwrap().as_slice(),
        &[first]
    );
}
