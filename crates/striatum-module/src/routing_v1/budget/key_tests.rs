use super::moves::{extension_id, Move};
use super::{AdmissionError, Estimate, Pass, Phase};
use cortexkit_role_budget::{Kind, VerdictRequest};
use serde_json::json;
use std::sync::Arc;

#[test]
fn an_extension_id_is_bounded_and_belongs_to_one_move_onto_one_key() {
    let id = |principal: &str, run: &str, step, key| {
        let ask = extension_request(key);
        extension_id(
            &(principal.into(), run.into()),
            step,
            &ask,
            Some(99),
            None,
            false,
        )
    };
    let continuation = |selection| Move::Continuation { selection };
    let run = "a".repeat(128);
    let first = id("runner", &run, continuation("move"), "key-b");
    assert_eq!(first, id("runner", &run, continuation("move"), "key-b"));
    let reassignment = Move::Reassignment { admission: "move" };
    for other in [
        id("runner", &run, continuation("move"), "key-c"),
        id("runner", &run, continuation("next"), "key-b"),
        id("runner", &run, reassignment, "key-b"),
        id("runner", "other", continuation("move"), "key-b"),
        id("other", &run, continuation("move"), "key-b"),
        // The same bytes, divided differently.
        id("runner", &run, continuation("movek"), "ey-b"),
    ] {
        assert_ne!(first, other);
    }
    assert!(!first.contains("key-b"), "the login stays out of the id");
    assert!(first.starts_with("move-"));
    assert!(first.len() <= 128);
    assert!(first.bytes().all(|byte| (0x21..=0x7e).contains(&byte)));
}

fn extension_request(credential: &str) -> VerdictRequest {
    let mut ask = VerdictRequest::new("run", Kind::Model, 1);
    ask.credential_id = Some(credential.into());
    ask.hold_id = Some("fixture-hold".into());
    ask
}

#[test]
fn extension_ids_distinguish_all_spending_terms_but_not_the_decision_id() {
    let ask = extension_request("key-b");
    let run = ("runner".into(), "run".into());
    let step = Move::Continuation { selection: "move" };
    let id = |ask: &VerdictRequest, nanos, tier, credits| {
        extension_id(&run, step, ask, nanos, tier, credits)
    };

    // Unknown, explicit zero and the quoted minimum can all represent different
    // checks, even when both the unknown price and the minimum send one nano.
    let unknown = id(&ask, None, None, false);
    let zero = id(&ask, Some(0), None, false);
    let minimum = id(&ask, Some(1), None, false);
    assert_ne!(unknown, zero);
    assert_ne!(unknown, minimum);
    assert_ne!(zero, minimum);
    assert_eq!(minimum, id(&ask, Some(1), Some("standard"), false));
    assert_ne!(minimum, id(&ask, Some(1), Some("fast"), false));
    assert_ne!(minimum, id(&ask, Some(1), None, true));

    let mut other = ask.clone();
    other.decision_id = Some("fresh-routing-decision".into());
    assert_eq!(minimum, id(&other, Some(1), None, false));
    other.hold_id = Some("different-hold".into());
    assert_ne!(minimum, id(&other, Some(1), None, false));

    let scope_id = |agent: Option<&str>, project: Option<&str>| {
        let mut scoped = ask.clone();
        scoped.agent_id = agent.map(str::to_owned);
        scoped.project_id = project.map(str::to_owned);
        id(&scoped, Some(1), None, false)
    };
    assert_eq!(minimum, scope_id(None, None));
    assert_ne!(minimum, scope_id(Some(""), None));
    assert_ne!(minimum, scope_id(None, Some("")));
    assert_ne!(scope_id(Some(""), None), scope_id(None, Some("")));
    assert_ne!(
        scope_id(Some("agent-a"), Some("project-a")),
        scope_id(Some("agent-b"), Some("project-a"))
    );
    assert_ne!(
        scope_id(Some("agent-a"), Some("project-a")),
        scope_id(Some("agent-a"), Some("project-b"))
    );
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
            inheritance: None,
            changed_owner: None,
            plans_only: false,
            probe: false,
            needs_live_terms: false,
            choice_probe: false,
            choice_inputs: None,
            approval_retry: None,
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
            ("fixture-provider", "fixture-model", None),
            42,
            false,
            |_| true,
            || (None, Default::default(), None),
        )
        .is_ok());
    pass.note_paid_credits(true);
    assert!(matches!(
        pass.check(
            &result,
            "fixture",
            None,
            None,
            ("fixture-provider", "fixture-model", None),
            42,
            false,
            |_| true,
            || (None, Default::default(), None),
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
            inheritance: None,
            changed_owner: None,
            plans_only: false,
            probe: false,
            needs_live_terms: false,
            choice_probe: false,
            choice_inputs: None,
            approval_retry: None,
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
            ("fixture-provider", "fixture-model", None),
            42,
            false,
            |_| false,
            || (None, Default::default(), None),
        ),
        Err(AdmissionError::Budget)
    ));
    let proposal = output.lock().unwrap().take().unwrap();
    let commit = Pass {
        decision_id: pass.decision_id,
        phase: Phase::Commit {
            proposal,
            choice: None,
            hold: None,
            places_hold: false,
            estimate: Estimate {
                rule: "fixture",
                nanos: Some(1),
            },
            price_check: None,
            hold_check: None,
            approval_check: None,
            approval_resolution: None,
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
            ("fixture-provider", "fixture-model", None),
            42,
            false,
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
fn an_answer_about_an_unknown_price_does_not_cover_a_new_payer() {
    let output = Arc::default();
    let probe = Pass {
        decision_id: "fixture-decision".into(),
        phase: Phase::Propose {
            output: Arc::clone(&output),
            admission_body: Arc::default(),
            standing: None,
            paid_credits: Arc::default(),
            run: Arc::default(),
            inheritance: None,
            changed_owner: None,
            plans_only: false,
            probe: false,
            needs_live_terms: false,
            choice_probe: false,
            choice_inputs: None,
            approval_retry: None,
        },
    };
    let result = json!({
        "account":{"account_id":"fixture-account","credential_id":"fixture-credential","method":"apikey"},
        "reason":{"decision_id":"fixture-decision"}
    });
    let check = |pass: &Pass| {
        pass.check(
            &result,
            "same-input",
            None,
            None,
            ("fixture-provider", "fixture-model", None),
            42,
            false,
            |_| false,
            || (None, Default::default(), None),
        )
    };
    assert!(matches!(check(&probe), Err(AdmissionError::Budget)));
    let commit = Pass {
        decision_id: probe.decision_id,
        phase: Phase::Commit {
            proposal: output.lock().unwrap().take().unwrap(),
            choice: None,
            hold: None,
            places_hold: false,
            estimate: Estimate {
                rule: "unpriced",
                nanos: None,
            },
            price_check: Some(super::price_check::Check::unpriced()),
            hold_check: None,
            approval_check: None,
            approval_resolution: None,
            run: Arc::default(),
            changed: Arc::default(),
        },
    };
    assert!(check(&commit).is_ok());
    commit.note_paid_credits(true);
    assert!(matches!(check(&commit), Err(AdmissionError::Budget)));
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
