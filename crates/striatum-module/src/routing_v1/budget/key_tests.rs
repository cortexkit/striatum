use super::moves::{extension_id, Move};
use super::{estimate, AdmissionError, Estimate, Pass, Phase, PriceInputs, Proposal};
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
        search: None,
        decision_id: "fixture-decision".into(),
        phase: Arc::new(Phase::Propose {
            output: Arc::clone(&output),
            admission_body: Arc::default(),
            standing: None,
            paid_credits: Arc::default(),
            credit_at_ms: 0,
            run: Arc::default(),
            inheritance: None,
            changed_owner: None,
            plans_only: false,
            probe: false,
            needs_live_terms: false,
            choice_probe: false,
            key_search_probe: false,
            choice_inputs: None,
            approval_retry: None,
        }),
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
            |_| PriceInputs::default(),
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
            |_| PriceInputs::default(),
        ),
        Err(AdmissionError::Budget)
    ));
    assert_eq!(
        output.lock().unwrap().as_ref().unwrap().credential_id,
        "fixture-credential"
    );
}

#[test]
fn a_paid_extra_price_recheck_uses_the_proposals_call_time() {
    let output = Arc::default();
    let pass = Pass {
        search: None,
        decision_id: "fixture-decision".into(),
        phase: Arc::new(Phase::Propose {
            output: Arc::clone(&output),
            admission_body: Arc::default(),
            standing: None,
            paid_credits: Arc::default(),
            credit_at_ms: 99,
            run: Arc::default(),
            inheritance: None,
            changed_owner: None,
            plans_only: false,
            probe: false,
            key_search_probe: false,
            needs_live_terms: false,
            choice_probe: false,
            choice_inputs: None,
            approval_retry: None,
        }),
    };
    let result = json!({
        "account":{"account_id":"fixture-account","credential_id":"fixture-credential","method":"oauth"},
        "reason":{"decision_id":"fixture-decision"}
    });
    // At 100 no credit price is available. Rechecking an earlier
    // proposal should still ask for the price at 99.
    let prices = |at_ms| PriceInputs {
        credit_rates: (at_ms == Some(99)).then_some((2.0, 0.0, None)),
        ..Default::default()
    };
    pass.note_paid_credits(true);
    assert!(matches!(
        pass.check(
            &result,
            "same-input",
            None,
            None,
            ("fixture-provider", "fixture-model", None),
            1,
            false,
            |_| true,
            prices
        ),
        Err(AdmissionError::Budget)
    ));
    let proposal = output.lock().unwrap().take().unwrap();
    let estimate = proposal.step_estimate(99, None, || unreachable!()).unwrap();
    assert_eq!(estimate.nanos, Some(2_000));
    let commit = Pass {
        search: None,
        decision_id: pass.decision_id,
        phase: Arc::new(Phase::Commit {
            proposal,
            choice: None,
            hold: None,
            places_hold: false,
            estimate,
            price_check: Some(super::price_check::Check::extension(estimate.nanos, None)),
            hold_check: None,
            approval_check: None,
            approval_resolution: None,
            run: Arc::default(),
            paid_credits: Arc::default(),
            changed: Arc::default(),
        }),
    };
    commit.note_paid_credits(true);
    assert!(commit
        .check(
            &result,
            "same-input",
            None,
            None,
            ("fixture-provider", "fixture-model", None),
            1,
            false,
            |_| true,
            prices
        )
        .is_ok());
}

#[test]
fn a_changed_chosen_tier_cannot_commit_the_original_verdict() {
    let output = Arc::default();
    let pass = Pass {
        search: None,
        decision_id: "fixture-decision".into(),
        phase: Arc::new(Phase::Propose {
            output: Arc::clone(&output),
            admission_body: Arc::default(),
            standing: None,
            paid_credits: Arc::default(),
            credit_at_ms: 0,
            run: Arc::default(),
            inheritance: None,
            changed_owner: None,
            plans_only: false,
            probe: false,
            needs_live_terms: false,
            choice_probe: false,
            key_search_probe: false,
            choice_inputs: None,
            approval_retry: None,
        }),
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
            |_| PriceInputs::default(),
        ),
        Err(AdmissionError::Budget)
    ));
    let proposal = output.lock().unwrap().take().unwrap();
    let commit = Pass {
        search: None,
        decision_id: pass.decision_id,
        phase: Arc::new(Phase::Commit {
            proposal,
            choice: None,
            hold: None,
            places_hold: false,
            estimate: Estimate {
                rule: "fixture",
                nanos: Some(1),
                output_tokens: None,
            },
            price_check: None,
            hold_check: None,
            approval_check: None,
            approval_resolution: None,
            run: Arc::default(),
            paid_credits: Arc::default(),
            changed: Arc::default(),
        }),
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
            |_| unreachable!(),
        )
    };
    assert!(check(&result).is_ok());
    result["service_tier_chosen"] = json!("ultrafast");
    assert!(matches!(check(&result), Err(AdmissionError::Budget)));
    assert!(commit.rolled_back());
}

fn paid_by(method: &str) -> serde_json::Value {
    json!({
        "account":{"account_id":"fixture-account","credential_id":"fixture-credential","method":method},
        "reason":{"decision_id":"fixture-decision"}
    })
}

fn check_unpriced(pass: &Pass, method: &str) -> Result<(), AdmissionError> {
    pass.check(
        &paid_by(method),
        "same-input",
        None,
        None,
        ("fixture-provider", "fixture-model", None),
        42,
        false,
        |_| false,
        |_| PriceInputs::default(),
    )
}

/// What is asked about work that draws credit on a login of this kind.
fn credit_proposal(method: &str) -> Proposal {
    let output = Arc::default();
    let propose = Pass {
        search: None,
        decision_id: "fixture-decision".into(),
        phase: Arc::new(Phase::Propose {
            output: Arc::clone(&output),
            admission_body: Arc::default(),
            standing: None,
            paid_credits: Arc::default(),
            credit_at_ms: 0,
            run: Arc::default(),
            inheritance: None,
            changed_owner: None,
            plans_only: false,
            probe: false,
            key_search_probe: false,
            needs_live_terms: false,
            choice_probe: false,
            choice_inputs: None,
            approval_retry: None,
        }),
    };
    propose.note_paid_credits(true);
    let asks = check_unpriced(&propose, method);
    assert!(matches!(asks, Err(AdmissionError::Budget)));
    let proposal = output.lock().unwrap().take();
    proposal.unwrap()
}

#[test]
fn first_step_and_legacy_requests_price_the_two_model_rates_without_a_billing_plane() {
    let mut fact = crate::tests::fact("fixture-provider", "fixture-model");
    fact.billing_plane = None;
    fact.input_rate = Some(5.0);
    fact.cost_per_m_tok_out = Some(25.0);
    fact.max_output_tokens = Some(2_000);
    let mut proposal = credit_proposal("apikey");
    proposal.credit_step = None;
    proposal.fact = Some(Arc::new(fact));
    for (input, first_step, nanos) in [(1_024, false, 55_120_000), (300_000, true, 1_550_000_000)] {
        proposal.input_tokens = input;
        proposal.first_step =
            first_step.then_some(crate::account_selection::admission::first_step::FirstStep {
                request_input_tokens: input,
                expected_cache_read_tokens: Some(290_000),
                run_id: None,
            });
        // Charge input at $5 (no cache rate) and output at $25 per million tokens.
        let estimate = proposal.step_estimate(99, None, || {}).unwrap();
        assert_eq!(estimate.nanos, Some(nanos));
        let question =
            VerdictRequest::new("fixture-step", Kind::Model, nanos).with_strict_placement();
        assert_eq!(
            proposal.asked_first_step(&question, estimate),
            first_step.then_some(nanos)
        );
    }
}

const UNPRICED: Estimate = Estimate {
    rule: "fixture",
    nanos: None,
    output_tokens: None,
};

/// A login whose kind was unknown can turn out to be a plan's that charges
/// extra. The Spending Tracker allowed the first case only, also when it placed
/// no hold.
#[test]
fn an_answer_doesnt_cover_a_plans_extra_that_nobody_asked_about() {
    for (asked, now, admits) in [
        ("unknown", "unknown", true),
        ("unknown", "oauth", false),
        ("oauth", "oauth", true),
        ("oauth", "unknown", false),
        ("apikey", "apikey", true),
    ] {
        let commit = Pass {
            search: None,
            decision_id: "fixture-decision".into(),
            phase: Arc::new(Phase::Commit {
                proposal: credit_proposal(asked),
                choice: None,
                hold: None,
                places_hold: false,
                estimate: UNPRICED,
                price_check: None,
                hold_check: None,
                approval_check: None,
                approval_resolution: None,
                run: Arc::default(),
                paid_credits: Arc::default(),
                changed: Arc::default(),
            }),
        };
        commit.note_paid_credits(true);
        let admitted = check_unpriced(&commit, now).is_ok();
        assert_eq!(admitted, admits, "{asked} to {now}");
        assert_eq!(commit.rolled_back(), !admits, "{asked} to {now}");
    }
}

/// The same for an open card. The questions are alike in everything that the
/// contract compares.
#[test]
fn an_open_card_covers_no_other_source_of_payment() {
    for (asked, now, covered) in [
        ("unknown", "unknown", true),
        ("unknown", "oauth", false),
        ("oauth", "oauth", true),
        ("oauth", "unknown", false),
    ] {
        let mut request = VerdictRequest::new("run", Kind::Model, estimate::UNPRICED_MINIMUM_NANOS)
            .with_strict_placement();
        request.credential_id = Some("fixture-credential".into());
        let card = super::QuestionTerms {
            proposal: credit_proposal(asked),
            request,
            unpriced: true,
            estimate: UNPRICED,
            paid: None,
            recovery: false,
        };
        let live = credit_proposal(now);
        let answer = live.covered_quote(
            &card,
            None,
            None,
            0,
            None,
            None,
            None,
            &crate::routing_v1::Caller::for_event("fixture-runner"),
        );
        assert_eq!(answer.unwrap().is_some(), covered, "{asked} to {now}");
    }
}

#[test]
fn an_answer_about_an_unknown_price_does_not_cover_a_new_payer() {
    let output = Arc::default();
    let probe = Pass {
        search: None,
        decision_id: "fixture-decision".into(),
        phase: Arc::new(Phase::Propose {
            output: Arc::clone(&output),
            admission_body: Arc::default(),
            standing: None,
            paid_credits: Arc::default(),
            credit_at_ms: 0,
            run: Arc::default(),
            inheritance: None,
            changed_owner: None,
            plans_only: false,
            probe: false,
            key_search_probe: false,
            needs_live_terms: false,
            choice_probe: false,
            choice_inputs: None,
            approval_retry: None,
        }),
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
            |_| PriceInputs::default(),
        )
    };
    assert!(matches!(check(&probe), Err(AdmissionError::Budget)));
    let commit = Pass {
        search: None,
        decision_id: probe.decision_id,
        phase: Arc::new(Phase::Commit {
            proposal: output.lock().unwrap().take().unwrap(),
            choice: None,
            hold: None,
            places_hold: false,
            estimate: Estimate {
                rule: "unpriced",
                nanos: None,
                output_tokens: None,
            },
            price_check: Some(super::price_check::Check::unpriced()),
            hold_check: None,
            approval_check: None,
            approval_resolution: None,
            run: Arc::default(),
            paid_credits: Arc::default(),
            changed: Arc::default(),
        }),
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
