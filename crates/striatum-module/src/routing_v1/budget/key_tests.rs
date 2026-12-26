use super::{continuation_budget_key, AdmissionError, Estimate, Pass, Phase};
use serde_json::json;
use std::sync::Arc;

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

#[test]
fn a_paid_subscription_probe_needs_a_spending_verdict() {
    let output = Arc::default();
    let pass = Pass {
        decision_id: "fixture-decision".into(),
        phase: Phase::Propose {
            output: Arc::clone(&output),
            admission_body: Arc::default(),
            standing: None,
            paid_credits: Arc::default(),
            run: Arc::default(),
            plans_only: false,
        },
    };
    let result = json!({
        "account":{"account_id":"fixture-account","credential_id":"fixture-credential","method":"oauth"},
        "reason":{"decision_id":"fixture-decision","code":"credential_fence_probe"}
    });
    assert!(pass
        .check(
            &result,
            "fixture",
            None,
            None,
            |_| true,
            || (None, 42, Default::default(), None)
        )
        .is_ok());
    pass.note_paid_credits(true);
    assert!(matches!(
        pass.check(
            &result,
            "fixture",
            None,
            None,
            |_| true,
            || (None, 42, Default::default(), None)
        ),
        Err(AdmissionError::Budget)
    ));
    assert_eq!(
        output.lock().unwrap().as_ref().unwrap().credential_id,
        "fixture-credential"
    );
}

#[test]
fn a_changed_chosen_tier_cannot_commit_the_original_verdict() {
    let output = Arc::default();
    let pass = Pass {
        decision_id: "fixture-decision".into(),
        phase: Phase::Propose {
            output: Arc::clone(&output),
            admission_body: Arc::default(),
            standing: None,
            paid_credits: Arc::default(),
            run: Arc::default(),
            plans_only: false,
        },
    };
    let mut result = json!({
        "account":{"account_id":"fixture-account","credential_id":"fixture-credential","method":"apikey"},
        "reason":{"decision_id":"fixture-decision"},
        "service_tier_chosen":"fast"
    });
    assert!(matches!(
        pass.check(
            &result,
            "same-input",
            None,
            None,
            |_| false,
            || (None, 42, Default::default(), None)
        ),
        Err(AdmissionError::Budget)
    ));
    let proposal = output.lock().unwrap().take().unwrap();
    let commit = Pass {
        decision_id: pass.decision_id,
        phase: Phase::Commit {
            proposal,
            hold: None,
            places_hold: false,
            estimate: Estimate {
                rule: "fixture",
                nanos: Some(1),
            },
            run: Arc::default(),
            changed: Arc::default(),
        },
    };
    let check = |result: &serde_json::Value| {
        commit.check(
            result,
            "same-input",
            None,
            None,
            |_| false,
            || unreachable!(),
        )
    };
    assert!(check(&result).is_ok());
    result["service_tier_chosen"] = json!("ultrafast");
    assert!(matches!(check(&result), Err(AdmissionError::Budget)));
    assert!(commit.rolled_back());
}

#[test]
fn a_login_of_unknown_kind_counts_as_a_key_that_is_paid_by_use() {
    for (method, paid) in [
        (Some("apikey"), true),
        (Some("gateway"), true),
        (Some("unknown"), true),
        (None, true),
        (Some("oauth"), false),
        (Some("chatgpt"), false),
        (Some("antigravity"), false),
    ] {
        assert_eq!(super::may_pay_by_use(method), paid, "{method:?}");
    }
}
