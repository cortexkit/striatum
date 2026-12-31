use super::*;
use crate::fusiform_catalog::PlaneCatalog;
use crate::routing_v1::budget::{proposal_input_tokens, ServedRun};
use serde_json::json;
use std::sync::Arc;
use striatum_core::{billing::BillingRate, ModelFact};

const IDENTITY: Identity<'static> = Identity {
    principal: "reserved:fixture-runner",
    admission: "step-1",
    operation: Operation::Reassign { pin: ("pin-1", 3) },
};
const SCOPE: Scope<'static> = Scope {
    agent: Some("fixture-agent"),
    project: Some("fixture-project"),
};

fn choice(
    identity: Identity<'_>,
    scope: Scope<'_>,
    proposal: &Proposal,
    quote: Quote,
    form: AmountForm,
    at_ms: u64,
) -> SpendingChoice {
    super::choice(
        identity,
        scope,
        proposal,
        quote,
        form,
        &PriceWindow::at(proposal, at_ms),
        false,
    )
}

fn proposal() -> Proposal {
    Proposal {
        requires_verdict: true,
        decision_id: "allocation-1".into(),
        credential_id: "credential-1".into(),
        account_id: "account-1".into(),
        route: RouteTerms::new("fixture-api", "SampleModel", None, Some("apikey")),
        fingerprint: "fingerprint-1".into(),
        chosen_tier: None,
        admission_body: None,
        select_id: None,
        select_task_usd: Some(0.0000000001),
        fact: None,
        login_prices_loaded: true,
        input_tokens: 1,
        first_step: None,
        time_windows: Default::default(),
        run: Some(ServedRun {
            admission_id: "first-admission".into(),
            key: "first-admission".into(),
            stays: true,
        }),
        inherited: None,
        on_credit: false,
        uses_paid_credits: false,
        paid_extra: false,
        credit_step: None,
    }
}

fn step(proposal: &Proposal, identity: Identity<'_>, scope: Scope<'_>) -> SpendingChoice {
    choice(
        identity,
        scope,
        proposal,
        proposal.step_quote(0, None, || {}).unwrap(),
        AmountForm::Omitted,
        0,
    )
}

#[test]
fn the_choice_binds_request_identity_and_charged_scope() {
    let proposal = proposal();
    let original = step(&proposal, IDENTITY, SCOPE);
    for changed in [
        Identity {
            principal: "reserved:another-runner",
            ..IDENTITY
        },
        Identity {
            admission: "step-2",
            ..IDENTITY
        },
        Identity {
            operation: Operation::Renew { pin: ("pin-1", 3) },
            ..IDENTITY
        },
        Identity {
            operation: Operation::Reassign { pin: ("pin-2", 3) },
            ..IDENTITY
        },
        Identity {
            operation: Operation::Reassign { pin: ("pin-1", 4) },
            ..IDENTITY
        },
    ] {
        assert_ne!(original, step(&proposal, changed, SCOPE));
    }
    for changed in [
        Scope {
            agent: Some("another-agent"),
            ..SCOPE
        },
        Scope {
            project: Some("another-project"),
            ..SCOPE
        },
        Scope {
            agent: None,
            ..SCOPE
        },
    ] {
        assert_ne!(original, step(&proposal, IDENTITY, changed));
    }
    let continuation = |run, selection| {
        step(
            &proposal,
            Identity {
                operation: Operation::Continue { run, selection },
                ..IDENTITY
            },
            SCOPE,
        )
    };
    assert_ne!(
        continuation("run-1", "selection-1"),
        continuation("run-2", "selection-1")
    );
    assert_ne!(
        continuation("run-1", "selection-1"),
        continuation("run-1", "selection-2")
    );
    let admit = |fork_of| {
        step(
            &proposal,
            Identity {
                operation: Operation::Admit { fork_of },
                ..IDENTITY
            },
            SCOPE,
        )
    };
    assert_ne!(admit(None), admit(Some("parent-1")));
    // Neither split nor optional fields can borrow characters from a neighbor.
    let one = Identity {
        principal: "x/y",
        admission: "z",
        ..IDENTITY
    };
    let two = Identity {
        principal: "x",
        admission: "y/z",
        ..IDENTITY
    };
    assert_ne!(step(&proposal, one, SCOPE), step(&proposal, two, SCOPE));
    assert_ne!(
        step(
            &proposal,
            IDENTITY,
            Scope {
                agent: None,
                ..SCOPE
            }
        ),
        step(
            &proposal,
            IDENTITY,
            Scope {
                agent: Some(""),
                ..SCOPE
            }
        )
    );
}

#[test]
fn an_unpriced_choice_still_binds_the_actual_route_and_payer() {
    let proposal = proposal();
    let original = step(&proposal, IDENTITY, SCOPE);
    let changed = |mutate: fn(&mut Proposal)| {
        let mut next = proposal.clone();
        mutate(&mut next);
        step(&next, IDENTITY, SCOPE)
    };
    for mutate in [
        (|p| p.route.provider = "Fixture-api".into()) as fn(&mut Proposal),
        |p| p.route.model = "sampleModel".into(),
        |p| p.route.requested_model = "sampleModel".into(),
        |p| p.account_id = "account-2".into(),
        |p| p.credential_id = "credential-2".into(),
        |p| p.route.method = Some("gateway".into()),
        |p| p.on_credit = true,
        |p| p.uses_paid_credits = true,
        |p| p.requires_verdict = false,
        |p| p.select_id = Some("bound-selection".into()),
        |p| p.run.as_mut().unwrap().admission_id = "different-admission".into(),
        |p| p.input_tokens = 2,
    ] {
        assert_ne!(original, changed(mutate));
    }
    assert_eq!(original, changed(|p| p.decision_id = "allocation-2".into()));
    assert_eq!(
        original,
        changed(|p| p.fingerprint = "other-byte-count".into())
    );
    assert_eq!(
        original,
        changed(|p| p.input_tokens = proposal_input_tokens(None, 4))
    );
    assert_eq!(
        original,
        changed(|p| p.input_tokens = proposal_input_tokens(None, 3))
    );
}

fn priced() -> Proposal {
    let mut proposal = proposal();
    proposal.fact = Some(Arc::new(serde_json::from_value::<ModelFact>(json!({
        "providerID":"fixture-api", "modelID":"SampleModel",
        "scores":{"elo":1000, "eq":60, "speed":60}, "confidence":"curated",
        "maxOutputTokens":1,
        "billingPlane":{
            "provider_id":"fixture-api", "auth_method":"apikey", "kind":"upstream", "selection_reason":"fixture",
            "rates":{
                "rate.input":{"state":"priced","rate":0.0001},
                "rate.output":{"state":"priced","rate":0.0001},
                "rate.input.mode.flex":{"state":"priced","rate":0.00004},
                "rate.output.mode.flex":{"state":"priced","rate":0.00004},
                "rate.input.mode.spot":{"state":"priced","rate":0.00004},
                "rate.output.mode.spot":{"state":"priced","rate":0.00004}
            }
        }
    })).unwrap()));
    proposal
}

fn set_rate(proposal: &mut Proposal, rate: &str, value: f64) {
    Arc::make_mut(proposal.fact.as_mut().unwrap())
        .billing_plane
        .as_mut()
        .unwrap()
        .rates
        .insert(rate.into(), BillingRate::Priced { rate: value });
}

#[test]
fn flex_and_spot_bind_chosen_and_standard_rates_at_the_same_rounded_amount() {
    let mut proposal = priced();
    let mut before = None;
    let digest = |proposal: &Proposal| {
        let quote = proposal.step_quote(0, None, || {}).unwrap();
        assert_eq!(quote.estimate.nanos, Some(1));
        choice(IDENTITY, SCOPE, proposal, quote, AmountForm::Quoted, 0)
    };
    for (tier, unrelated) in [("flex", "spot"), ("spot", "flex")] {
        proposal.chosen_tier = Some(tier.into());
        let original = digest(&proposal);
        assert_ne!(Some(&original), before.as_ref());
        before = Some(original.clone());
        let mut changed = proposal.clone();
        set_rate(&mut changed, &format!("rate.input.mode.{tier}"), 0.00005);
        assert_ne!(original, digest(&changed));
        let mut changed = proposal.clone();
        set_rate(&mut changed, "rate.input", 0.0002);
        assert_ne!(original, digest(&changed));
        let mut changed = proposal.clone();
        set_rate(&mut changed, &format!("rate.input.mode.{unrelated}"), 4.0);
        assert_eq!(original, digest(&changed));
        Arc::make_mut(changed.fact.as_mut().unwrap()).notes =
            Some("unrelated catalog annotation".into());
        assert_eq!(original, digest(&changed));
    }
}

#[test]
fn quote_basis_and_amount_form_are_independent_of_rounded_nanos() {
    let proposal = priced();
    let step = proposal.step_quote(0, None, || {}).unwrap();
    let run = proposal.whole_run_quote(0).unwrap();
    let digest = |quote, form| choice(IDENTITY, SCOPE, &proposal, quote, form, 0);
    assert_eq!(step.estimate.nanos, Some(1));
    assert_eq!(run.estimate.nanos, Some(1));
    let quoted = digest(step, AmountForm::Quoted);
    assert_ne!(quoted, digest(run, AmountForm::Quoted));
    assert_ne!(quoted, digest(step, AmountForm::Omitted));
    assert_ne!(quoted, digest(step, AmountForm::StandIn));
    let unpriced = self::proposal().step_quote(0, None, || {}).unwrap();
    assert_ne!(
        digest(unpriced, AmountForm::StandIn),
        digest(unpriced, AmountForm::Omitted)
    );
    let mut changed = step;
    changed.estimate.nanos = Some(2);
    assert_ne!(quoted, digest(changed, AmountForm::Quoted));
}

#[test]
fn different_active_price_windows_can_quote_the_same_amount() {
    let window = |name, start, end, model| {
        json!({
            "provider":"fixture-api", "window":name, "models":[model], "timezone":"UTC",
            "spans":[{"weekdays":[4],"start_minute":start,"end_minute":end}],
            "multiplier":{"numerator":2,"denominator":1}, "established_at_ms":0
        })
    };
    let catalog = |extra| {
        let mut windows = vec![
            window("first", 0, 1, "SampleModel"),
            window("second", 1, 2, "SampleModel"),
        ];
        if extra {
            windows.push(window("unrelated", 0, 2, "OtherModel"));
        }
        PlaneCatalog::default()
            .with_test_catalog(
                &serde_json::to_vec(&json!({
                    "catalog_version":1, "resolved_at_ms":0, "models":{}, "time_windows":windows
                }))
                .unwrap(),
            )
            .time_windows_for("fixture-api/SampleModel")
    };
    let mut proposal = priced();
    proposal.time_windows = catalog(false);
    let digest = |proposal: &Proposal, at_ms| {
        let quote = proposal.step_quote(at_ms, None, || {}).unwrap();
        assert_eq!(quote.estimate.nanos, Some(1));
        choice(IDENTITY, SCOPE, proposal, quote, AmountForm::Quoted, at_ms)
    };
    assert_eq!(proposal.time_windows.multiplier_at(0), Some(2.0));
    assert_eq!(proposal.time_windows.multiplier_at(60_000), Some(2.0));
    let first = digest(&proposal, 0);
    assert_eq!(first, digest(&proposal, 1000));
    assert_ne!(first, digest(&proposal, 60_000));
    proposal.time_windows = catalog(true);
    assert_eq!(first, digest(&proposal, 0));
}
