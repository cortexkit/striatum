use super::*;
use crate::routing_v1::budget::{Estimate, Kind, VerdictRequest};
use serde_json::json;

fn terms(id: &str) -> QuestionTerms {
    QuestionTerms {
        proposal: Proposal {
            requires_verdict: true,
            decision_id: "fixture-decision".into(),
            credential_id: "fixture-login".into(),
            account_id: "fixture-account".into(),
            route: crate::routing_v1::budget::choice_digest::RouteTerms::new(
                "fixture-provider",
                "fixture-model",
                None,
                None,
            ),
            fingerprint: "fixture-fingerprint".into(),
            chosen_tier: None,
            admission_body: None,
            select_id: None,
            select_task_usd: None,
            fact: None,
            login_prices_loaded: true,
            input_tokens: 0,
            first_step: None,
            time_windows: Default::default(),
            run: None,
            inherited: None,
            on_credit: false,
            uses_paid_credits: false,
            paid_extra: false,
            credit_step: None,
        },
        request: VerdictRequest::new(id, Kind::Model, 1),
        unpriced: false,
        estimate: Estimate {
            rule: "fixture-test",
            nanos: Some(1),
            output_tokens: None,
        },
        paid: None,
        recovery: false,
    }
}

#[test]
fn kept_questions_eviction_follows_send_order_and_installations_start_empty() {
    let mut kept = KeptQuestions::default();
    let keys: Vec<Key> = (0..=4_096)
        .map(|index| ("fixture-runner".into(), format!("fixture-work-{index}")))
        .collect();
    let admission = |index: usize| Scope {
        original: &keys[index],
        continuation: None,
    };
    // The oldest send may time out last, but it is still the first to evict.
    for index in (0..keys.len()).rev() {
        kept.insert(admission(index), terms(&keys[index].1), index as u64);
    }
    assert_eq!(kept.len, 4_096);
    assert!(kept.get(admission(0)).is_none());
    assert!(kept.get(admission(1)).is_some());
    assert!(kept.get(admission(4_096)).is_some());
    kept.set_generation(1);
    assert!(kept.get(admission(1)).is_none());
    assert!(kept.get(admission(4_096)).is_none());
    assert_eq!(kept.len, 0);
}

#[test]
fn kept_questions_match_parsed_continuations_and_end_with_the_run() {
    let mut kept = KeptQuestions::default();
    let original = ("fixture-runner".into(), "fixture-admission".into());
    let first: ContinueRequest = serde_json::from_value(json!({
        "mode":"continue", "run_id":"fixture-run", "admission_id":original.1,
        "conversation_key":"fixture-chat", "previous_decision_id":"fixture-decision",
        "exhausted":{"credential_id":"fixture-login", "account":"fixture-account",
            "limit_window":"five_hour", "observed_at_ms":100},
        "selection_id":"fixture-selection"
    }))
    .unwrap();
    let mut second = first.clone();
    second.exhausted.observed_at_ms += 1;
    let first = Scope {
        original: &original,
        continuation: Some(&first),
    };
    let second = Scope {
        continuation: Some(&second),
        ..first
    };
    kept.insert(first, terms("fixture-first-extension"), 1);
    assert!(kept.get(second).is_none());
    kept.insert(second, terms("fixture-second-extension"), 2);
    assert_eq!(
        kept.get(first).unwrap().request.request_id,
        "fixture-first-extension"
    );
    kept.forget(first);
    assert!(kept.get(first).is_none());
    assert!(kept.get(second).is_some());
    kept.end(&original);
    assert!(kept.get(second).is_none());
    assert_eq!(kept.len, 0);
}
