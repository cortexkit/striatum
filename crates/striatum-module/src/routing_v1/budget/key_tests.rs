use super::continuation_budget_key;

#[test]
fn a_long_admission_id_gets_a_bounded_stable_extension_key() {
    let run = "a".repeat(128);
    let first = continuation_budget_key(&run, 0);
    assert_eq!(
        continuation_budget_key("fixture-run", 0),
        "fixture-run:continue-1"
    );
    assert_eq!(first, continuation_budget_key(&run, 0));
    assert_ne!(first, continuation_budget_key(&run, 1));
    assert!(first.starts_with("continue-"));
    assert!(first.len() <= 128);
    assert!(first.bytes().all(|byte| (0x21..=0x7e).contains(&byte)));
}
