use super::*;

#[test]
fn a_full_alias_set_prevents_proving_that_another_question_is_separate() {
    let mut approvals = Approvals::default();
    let row = ApprovalIssuer {
        key: ApprovalIssuerKey {
            issuer: "fixture-owner".into(),
            principal: "fixture-principal".into(),
            admission_id: "fixture-first-move".into(),
            card_id: "fixture-card".into(),
        },
        spending_request_id: Some("fixture-original-question".into()),
        run_admission_id: Some("fixture-run".into()),
        resolved: false,
    };
    let work = (row.key.principal.clone(), "fixture-other-move".into());
    let run = (row.key.principal.clone(), "fixture-run".into());
    let not_separate = |question: Option<&str>, candidate: &str| {
        question.is_none_or(|question| question == candidate)
    };
    let binding = approvals.insert(row.clone(), true);
    for alias in 0..15 {
        let alias = format!("fixture-alias-{alias}");
        binding.observe_request(&alias);
        binding.observe_request(&alias);
    }
    assert!(
        approvals.any_choice_question(&work, Some(&run), |_, request| {
            not_separate(request, "fixture-alias-0")
        })
    );
    assert!(
        !approvals.any_choice_question(&work, Some(&run), |_, request| {
            not_separate(request, "fixture-unseen-question")
        })
    );

    let binding = approvals.insert(row.clone(), true);
    binding.observe_request("fixture-alias-15");
    binding.observe_request("fixture-over-cap");
    assert_eq!(binding.observed_request_ids.len(), 16);
    assert!(binding.observed_request_ids.contains("fixture-alias-0"));
    assert!(!binding.observed_request_ids.contains("fixture-over-cap"));
    assert_eq!(binding.row, row);
    assert!(
        approvals.any_choice_question(&work, Some(&run), |_, request| {
            not_separate(request, "fixture-unseen-question")
        })
    );

    approvals.resolved(&(&row.key).into());
    assert!(
        !approvals.any_choice_question(&work, Some(&run), |_, request| {
            not_separate(request, "fixture-unseen-question")
        })
    );
}
