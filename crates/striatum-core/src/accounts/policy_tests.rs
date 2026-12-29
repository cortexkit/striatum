use super::*;

const NOW: i64 = 1_800_000_000_000;

fn request() -> AccountRequest {
    serde_json::from_value(serde_json::json!({
        "principal":"runner", "provider":"test-provider", "model":"model", "affinity_model":"model",
        "conversation_key":"abc", "conversation_key_source":"caller", "caller":"plugin",
        "via_safety_recovery":false, "initial_input_bytes":4096, "initial_input_estimated":false,
        "candidates":null, "requested_account":null, "preferred_existing_account":null, "hold_wait_max_s":900
    })).unwrap()
}

fn view(id: &str) -> AccountView {
    AccountView {
        account_id: id.into(),
        routing_provider: "test-provider".into(),
        refresh_adapter: "adapter".into(),
        credentials: vec![CredentialRecord {
            credential_id: format!("credential-{id}"),
            default_record: true,
            shared_copy: false,
            needs_reauth: false,
        }],
        model_reach: ModelReach::All,
        quota: None,
    }
}

fn state(ids: &[&str]) -> AllocatorState {
    AllocatorState {
        roster: Some(Roster {
            view_digest: "vault".into(),
            fetched_at_ms: NOW,
            accounts: ids.iter().map(|id| view(id)).collect(),
        }),
        affinity: None,
        fences: Vec::new(),
        principal_exclusions: Vec::new(),
        admissions: Vec::new(),
        operator_override: None,
        policy: AllocatorPolicy::default(),
    }
}

fn fence(id: &str, reset: ResetTime) -> Fence {
    Fence {
        account_id: id.into(),
        pool: None,
        recovery_set: vec![],
        observed_at_ms: NOW,
        reset,
        retry_hint_ms: None,
        source: ConfirmationSource::BrocaAccountLimit,
    }
}

fn affinity() -> ConversationAffinity {
    ConversationAffinity {
        pin_id: "pin".into(),
        account_id: "a".into(),
        credential_id: "credential-a".into(),
        affinity_model: "model".into(),
        pin_generation: 1,
        expires_at_ms: NOW + 60_000,
        lease_active: true,
    }
}

fn chosen(decision: Decision) -> String {
    match decision.outcome {
        Outcome::Admit(admission) => admission.account_id,
        other => panic!("{other:?}"),
    }
}

#[test]
fn restricted_allocation_binds_the_covered_sibling_in_either_row_order() {
    use allowance::AllowanceState;

    for reverse in [false, true] {
        let mut state = state(&["a"]);
        state.policy.strategy = AccountStrategy::Ordered;
        let records = &mut state.roster.as_mut().unwrap().accounts[0].credentials;
        records.push(CredentialRecord {
            credential_id: "covered".into(),
            default_record: false,
            shared_copy: true,
            needs_reauth: false,
        });
        if reverse {
            records.reverse();
        }
        let allowance = |_: &str, id: &str| (id == "covered").then_some(AllowanceState::Eligible);
        let mut exact = request();
        exact.requested_account = Some(AccountRef::CredentialId("credential-a".into()));
        for request in [request(), exact] {
            let ordinary = decide(&request, &state, NOW);
            assert_eq!(ordinary.admission().unwrap().credential_id, "credential-a");
            let result = decide_without_extra_cost(
                &request,
                &state,
                NOW,
                &AllocationContext::default(),
                allowance,
            )
            .unwrap();
            let grant = result.admission().unwrap();
            assert_eq!(grant.credential_id, "covered");
            assert!(!grant.uses_paid_credits);
        }

        state.affinity = Some(affinity());
        let retained = decide_without_extra_cost(
            &request(),
            &state,
            NOW,
            &AllocationContext::default(),
            allowance,
        )
        .unwrap();
        assert_eq!(retained.admission().unwrap().credential_id, "covered");
        let renewal = AllocationContext {
            renewal: true,
            ..Default::default()
        };
        let fork = AllocationContext {
            fork_parent: Some(policy::ForkParent {
                admission_id: "parent".into(),
                account_id: "a".into(),
                credential_id: "credential-a".into(),
                pin_id: "pin".into(),
                pin_generation: 1,
                blocked_until_ms: None,
            }),
            ..Default::default()
        };
        for bound in [&renewal, &fork] {
            assert_eq!(
                decide_with_context(&request(), &state, NOW, bound)
                    .admission()
                    .unwrap()
                    .credential_id,
                "credential-a"
            );
            assert_eq!(
                decide_without_extra_cost(&request(), &state, NOW, bound, allowance).unwrap_err(),
                CostRefusal::NoCoverage
            );
        }

        let mut pinned = affinity();
        pinned.credential_id = "covered".into();
        state.affinity = Some(pinned);
        assert_eq!(
            decide(&request(), &state, NOW)
                .admission()
                .unwrap()
                .credential_id,
            "credential-a",
            "ordinary retained work prefers the local copy"
        );
        let result = decide_without_extra_cost(
            &request(),
            &state,
            NOW,
            &AllocationContext::default(),
            allowance,
        )
        .unwrap();
        assert_eq!(result.admission().unwrap().credential_id, "covered");
    }
}

#[test]
fn restricted_allocation_does_not_count_an_uncovered_or_inaccessible_reset() {
    use allowance::AllowanceState::*;

    let mut state = state(&["a", "b", "paid"]);
    let allocator = AllocationContext::default();
    let allowance = |_: &str, id: &str| match id {
        "credential-a" => Some(Blocked {
            reset_at_ms: Some(NOW + 60_000),
        }),
        "credential-b" => Some(Blocked {
            reset_at_ms: Some(NOW + 30_000),
        }),
        _ => None,
    };
    let pick = |state: &AllocatorState| {
        decide_without_extra_cost(&request(), state, NOW, &allocator, allowance).unwrap_err()
    };
    assert_eq!(
        pick(&state),
        CostRefusal::Allowance {
            reset_at_ms: Some(NOW + 30_000)
        }
    );
    state.operator_override = Some(OperatorOverride {
        target: AccountRef::CredentialId("credential-a".into()),
    });
    assert_eq!(
        pick(&state),
        CostRefusal::Allowance {
            reset_at_ms: Some(NOW + 60_000)
        }
    );
    state.operator_override.as_mut().unwrap().target =
        AccountRef::CredentialId("credential-paid".into());
    assert_eq!(pick(&state), CostRefusal::NoCoverage);
}

#[test]
fn cost_refusal_does_not_move_an_override_to_another_login() {
    let mut state = state(&["paid", "covered"]);
    state.operator_override = Some(OperatorOverride {
        target: AccountRef::CredentialId("credential-paid".into()),
    });
    let allowance = |_: &str, id: &str| {
        (id == "credential-covered").then_some(allowance::AllowanceState::Eligible)
    };
    assert_eq!(
        decide_without_extra_cost(
            &request(),
            &state,
            NOW,
            &AllocationContext::default(),
            allowance
        )
        .unwrap_err(),
        CostRefusal::NoCoverage
    );
}

#[test]
fn cost_refusal_for_renewal_preserves_the_pins_principal_exclusion() {
    let mut state = state(&["a", "alternate"]);
    state.affinity = Some(affinity());
    state.principal_exclusions.push(PrincipalExclusion {
        principal: "runner".into(),
        credential_id: "credential-a".into(),
        roster_view_digest: "vault".into(),
        runner_view_digest: "runner-view".into(),
        recorded_at_ms: NOW,
    });
    let inputs = AllocationContext {
        renewal: true,
        ..Default::default()
    };
    let decision = decide_without_extra_cost(&request(), &state, NOW, &inputs, |_, _| {
        Some(allowance::AllowanceState::Eligible)
    })
    .expect("a principal exclusion is not a cost refusal");
    assert!(
        matches!(decision.outcome, Outcome::Refuse(refusal) if refusal.code == RefusalCode::AccountNotAuthorized)
    );
}

#[test]
fn cost_refusal_preserves_roster_reach_and_principal_refusals() {
    let mut state = state(&["covered", "paid"]);
    let allocation = AllocationContext::default();
    let allowance = |_: &str, id: &str| {
        (id == "credential-covered").then_some(allowance::AllowanceState::Unknown)
    };
    let check = |state: &AllocatorState, code, retry| {
        let decision = decide_without_extra_cost(&request(), state, NOW, &allocation, allowance)
            .expect("an ordinary refusal must not be relabeled as a cost refusal");
        let Outcome::Refuse(refusal) = decision.outcome else {
            panic!("expected a refusal, got {:?}", decision.outcome);
        };
        assert_eq!(refusal.code, code);
        assert_eq!(refusal.retry_after_s, retry);
    };
    let fresh = state.roster.clone().unwrap();
    state.roster = None;
    check(&state, RefusalCode::AccountSelectionUnavailable, Some(3));
    state.roster = Some(fresh.clone());
    state.roster.as_mut().unwrap().fetched_at_ms = NOW - state.policy.roster_max_age_ms;
    check(&state, RefusalCode::AccountSelectionUnavailable, Some(3));

    state.roster = Some(fresh.clone());
    for account in &mut state.roster.as_mut().unwrap().accounts {
        account.model_reach = ModelReach::Only(Vec::new());
    }
    check(&state, RefusalCode::AccountSelectionUnsupported, None);

    state.roster = Some(fresh);
    state.principal_exclusions.push(PrincipalExclusion {
        principal: "runner".into(),
        credential_id: "credential-covered".into(),
        roster_view_digest: "vault".into(),
        runner_view_digest: "runner-view".into(),
        recorded_at_ms: NOW,
    });
    check(&state, RefusalCode::AccountNotAuthorized, None);
}

#[test]
fn stale_partial_full_window_blocks_the_allowance_of_new_and_pinned_work() {
    use allowance::{AllowanceEvidence, AllowanceState};

    let reset = NOW + 60_000;
    let reading: QuotaReading = serde_json::from_value(serde_json::json!({
        "observed_at_ms": NOW - 60 * 60_000,
        "five_hour": {"used_percent": 100.0, "resets_at": {"kind": "at", "at_ms": reset},
            "window_minutes": 300, "source": "poll"},
        "scoped": {"kind": "missing"}
    }))
    .unwrap();
    for (pinned, renewal) in [(false, false), (true, false), (true, true)] {
        let mut state = state(&["a"]);
        state.affinity = pinned.then(affinity);
        let view = &mut state.roster.as_mut().unwrap().accounts[0];
        view.quota = Some(reading.clone());
        let context = AllocationContext {
            renewal,
            credits: [(
                "a".into(),
                CreditReading {
                    observed_at_ms: NOW,
                    spendable: false,
                    prepaid: false,
                },
            )]
            .into(),
            ..Default::default()
        };
        if pinned {
            assert_eq!(
                chosen(decide_with_context(&request(), &state, NOW, &context)),
                "a"
            );
        }
        let view = &state.roster.as_ref().unwrap().accounts[0];
        let allowance = |reading: &QuotaReading| {
            AllowanceEvidence {
                account_id: &view.account_id,
                model: "model",
                pool: None,
                reading: Some(reading),
                topology_complete: false,
                credit: &context,
                fences: &[],
                other_blocks: &[],
            }
            .evaluate(NOW, &state.policy)
        };
        assert_eq!(
            allowance(view.quota.as_ref().unwrap()),
            AllowanceState::Blocked {
                reset_at_ms: Some(reset)
            }
        );
        let mut room = reading.clone();
        room.five_hour.as_mut().unwrap().used_percent = 50.0;
        assert_eq!(allowance(&room), AllowanceState::Eligible);
    }
}

/// Bought credit pays for running work whose plan is used up. A signed-out login
/// of the same account that stands first in the list must not hide that, or the
/// spending limit isn't asked.
#[test]
fn a_renewal_beside_a_signed_out_login_still_counts_as_paid() {
    let mut state = state(&["a", "a", "b"]);
    let logins = &mut state.roster.as_mut().unwrap().accounts;
    logins[0].credentials[0].credential_id = "credential-old".into();
    logins[0].credentials[0].needs_reauth = true;
    state.affinity = Some(affinity());
    state.fences = vec![fence("a", ResetTime::At(NOW + 3_600_000))];
    let context = AllocationContext {
        renewal: true,
        credits: std::collections::BTreeMap::from([(
            "a".into(),
            CreditReading {
                spendable: true,
                observed_at_ms: NOW,
                prepaid: true,
            },
        )]),
        ..Default::default()
    };
    let decision = decide_with_context(&request(), &state, NOW, &context);
    let Outcome::Admit(admission) = decision.outcome else {
        panic!("{decision:?}");
    };
    assert_eq!(admission.credential_id, "credential-a");
    assert!(admission.uses_paid_credits);
}

#[test]
fn hold_controls_apply_in_order_to_any_blocking_window() {
    let mut state = state(&["a", "b"]);
    state.affinity = Some(affinity());
    let mut request = request();
    for pool in [
        None,
        Some(PoolKey::general(GeneralWindow::FiveHour)),
        Some(PoolKey::general(GeneralWindow::SevenDay)),
    ] {
        let mut block = fence("a", ResetTime::At(NOW + 600_001));
        block.pool = pool;
        state.fences = vec![block];
        let decision = decide(&request, &state, NOW);
        let Outcome::Hold(hold) = decision.outcome else {
            panic!("{decision:?}");
        };
        // SHA-256("abc") = ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad.
        // This published digest's first four bytes are 3128432319; mod 21 is 12.
        assert_eq!(hold.base_retry_after_s, 601);
        assert_eq!(hold.retry_after_s, 613);
        let no_wait = AllocationContext {
            hold_ok: Some(false),
            ..Default::default()
        };
        assert_eq!(
            chosen(decide_with_context(&request, &state, NOW, &no_wait)),
            "b"
        );
        state.policy.max_hold_s = 612;
        assert_eq!(chosen(decide(&request, &state, NOW)), "b");
        state.policy.max_hold_s = 900;
        request.hold_wait_max_s = 612;
        assert_eq!(chosen(decide(&request, &state, NOW)), "b");
        request.hold_wait_max_s = 900;
    }
    for reset in [ResetTime::Missing, ResetTime::At(NOW + 3 * 60 * 60_000)] {
        state.fences = vec![fence("a", reset)];
        assert_eq!(chosen(decide(&request, &state, NOW)), "b");
    }
}

#[test]
fn cold_model_holds_only_when_every_account_can_hold() {
    let mut state = state(&["a", "b"]);
    state.fences = vec![
        fence("a", ResetTime::At(NOW + 600_000)),
        fence("b", ResetTime::At(NOW + 700_000)),
    ];
    assert!(matches!(
        decide(&request(), &state, NOW).outcome,
        Outcome::Hold(_)
    ));
    state.fences[1].reset = ResetTime::Missing;
    assert!(matches!(
        decide(&request(), &state, NOW).outcome,
        Outcome::Refuse(_)
    ));
}

#[test]
fn children_avoid_only_a_known_parent_when_an_alternative_exists() {
    let inputs = AllocationContext {
        parent_account_id: Some("a".into()),
        ..Default::default()
    };
    assert_eq!(
        chosen(decide_with_context(
            &request(),
            &state(&["a", "b"]),
            NOW,
            &inputs
        )),
        "b"
    );
    assert_eq!(
        chosen(decide_with_context(
            &request(),
            &state(&["a"]),
            NOW,
            &inputs
        )),
        "a"
    );
    assert_eq!(chosen(decide(&request(), &state(&["a", "b"]), NOW)), "a");
}

#[test]
fn strategies_order_within_the_supplied_account_class() {
    let mut state = state(&["a", "b"]);
    state.policy.strategy = AccountStrategy::Ordered;
    state.policy.account_order = vec!["a".into(), "b".into()];
    assert_eq!(chosen(decide(&request(), &state, NOW)), "a");
    state.policy.fallback_first = true;
    assert_eq!(chosen(decide(&request(), &state, NOW)), "b");
    state.policy.strategy = AccountStrategy::RoundRobin;
    state.admissions.push(AdmissionDemand {
        account_id: "a".into(),
        state: AdmissionState::Reserved,
        request_bytes: 4096,
        committed_at_ms: NOW,
    });
    assert_eq!(chosen(decide(&request(), &state, NOW)), "b");
    state.affinity = Some(affinity());
    state.policy.strategy = AccountStrategy::Hybrid;
    assert_eq!(chosen(decide(&request(), &state, NOW)), "a");
    state.policy.strategy = AccountStrategy::Sticky;
    assert_eq!(chosen(decide(&request(), &state, NOW)), "a");
}

#[test]
fn fixed_order_keeps_an_existing_chat_after_the_first_account_recovers() {
    let mut state = state(&["a", "b"]);
    state.policy.strategy = AccountStrategy::Ordered;
    state.policy.account_order = vec!["a".into(), "b".into()];
    state.affinity = Some(affinity());
    state.roster.as_mut().unwrap().accounts[0].quota = Some(weekly(100.0));
    state.fences.push(fence("a", ResetTime::At(NOW + 60_000)));
    let first = decide(&request(), &state, NOW);
    let admission = first.admission().unwrap();
    assert_eq!(admission.account_id, "b");
    assert!(matches!(
        admission.affinity,
        AffinityOutcome::New {
            pin_generation: 2,
            ..
        }
    ));
    let pin = ConversationAffinity {
        account_id: admission.account_id.clone(),
        credential_id: admission.credential_id.clone(),
        pin_generation: 2,
        ..affinity()
    };

    state.affinity = None;
    state.fences.clear();
    state.roster.as_mut().unwrap().accounts[0].quota = Some(weekly(10.0));
    let mut new_chat = request();
    new_chat.conversation_key = "new-chat".into();
    assert_eq!(chosen(decide(&new_chat, &state, NOW)), "a");

    state.affinity = Some(pin);
    let next = decide(&request(), &state, NOW);
    let admission = next.admission().unwrap();
    assert_eq!(
        admission.account_id, "b",
        "recovery alone must not move the chat"
    );
    assert_eq!(
        admission.affinity,
        AffinityOutcome::Retained {
            pin_id: "pin".into(),
            pin_generation: 2,
        }
    );

    let backoff = AllocationContext {
        route_fenced: ["b".into()].into(),
        pinned_backoff_until_ms: Some(NOW + 3_000),
        ..Default::default()
    };
    let waiting = decide_with_context(&request(), &state, NOW, &backoff);
    let hold = waiting.hold().unwrap();
    assert_eq!(hold.account_id, "b");
    assert_eq!(hold.basis, HoldBasis::TransientBackoff);

    state.fences.push(fence("b", ResetTime::At(NOW + 60_000)));
    let moved = decide(&request(), &state, NOW);
    assert_eq!(moved.admission().unwrap().account_id, "a");
    assert!(matches!(
        moved.explanation.affinity,
        AffinityNote::Invalidated {
            reason: InvalidationReason::ConfirmedExhaustion { .. },
            ..
        }
    ));
}

#[test]
fn fixed_order_reordering_keeps_the_pin_but_explicit_choice_and_round_robin_can_move_it() {
    let mut state = state(&["a", "b"]);
    state.policy.account_order = vec!["b".into(), "a".into()];
    state.affinity = Some(affinity());
    state.policy.strategy = AccountStrategy::Sticky;
    assert_eq!(chosen(decide(&request(), &state, NOW)), "a");
    state.policy.strategy = AccountStrategy::Ordered;
    assert_eq!(chosen(decide(&request(), &state, NOW)), "a");

    state.policy.account_order.reverse();
    state.policy.fallback_first = true;
    assert_eq!(chosen(decide(&request(), &state, NOW)), "a");
    state.policy.fallback_first = false;
    state
        .policy
        .account_request_principals
        .push("runner".into());
    let mut explicit = request();
    explicit.requested_account = Some(AccountRef::AccountId("b".into()));
    let decision = decide(&explicit, &state, NOW);
    let admission = decision.admission().unwrap();
    assert_eq!(admission.account_id, "b");
    assert_eq!(admission.reason, AdmitReason::RequestedAccount);

    state.policy.strategy = AccountStrategy::RoundRobin;
    state.admissions.push(AdmissionDemand {
        account_id: "a".into(),
        state: AdmissionState::Reserved,
        request_bytes: 4096,
        committed_at_ms: NOW,
    });
    assert_eq!(chosen(decide(&request(), &state, NOW)), "b");
}

#[test]
fn configured_account_order_keeps_unlisted_accounts_last() {
    let order = ["listed-b", "listed-c", "listed-a"];
    let main_first = ["listed-b", "listed-c", "listed-a", "extra-a", "extra-z"];
    let fallback_first = ["listed-a", "listed-c", "listed-b", "extra-a", "extra-z"];
    for strategy in [
        AccountStrategy::Ordered,
        AccountStrategy::RoundRobin,
        AccountStrategy::Hybrid,
        AccountStrategy::Sticky,
    ] {
        for reverse in [false, true] {
            let mut state = state(&["extra-z", "listed-a", "listed-b", "extra-a", "listed-c"]);
            state.policy.strategy = strategy;
            state.policy.account_order = order.map(String::from).to_vec();
            state.policy.fallback_first = reverse;

            let mut choices = Vec::new();
            for _ in 0..main_first.len() {
                let id = chosen(decide(&request(), &state, NOW));
                state
                    .roster
                    .as_mut()
                    .unwrap()
                    .accounts
                    .retain(|account| account.account_id != id);
                choices.push(id);
            }
            let expected = if reverse && strategy != AccountStrategy::Sticky {
                fallback_first
            } else {
                main_first
            };
            assert_eq!(choices, expected, "{strategy:?}, fallback-first={reverse}");
        }
    }
}

#[test]
fn absent_quota_still_spreads_new_sticky_conversations() {
    let mut state = state(&["a", "b"]);
    state.admissions.push(AdmissionDemand {
        account_id: "a".into(),
        state: AdmissionState::Reserved,
        request_bytes: 4096,
        committed_at_ms: NOW,
    });
    assert_eq!(chosen(decide(&request(), &state, NOW)), "b");
    state.affinity = Some(affinity());
    assert_eq!(
        chosen(decide(&request(), &state, NOW)),
        "a",
        "existing affinity remains sticky"
    );
}

#[test]
fn credits_require_all_exhausted_and_a_reading_under_fifteen_minutes() {
    let mut state = state(&["a", "b"]);
    state.policy.paid_credits = true;
    let mut inputs = AllocationContext::default();
    inputs.credits.insert(
        "a".into(),
        CreditReading {
            observed_at_ms: NOW,
            spendable: true,
            prepaid: false,
        },
    );
    let decision = decide_with_context(&request(), &state, NOW, &inputs);
    assert!(matches!(
        decision.outcome,
        Outcome::Admit(Admission {
            reason: AdmitReason::ColdScored,
            ..
        })
    ));
    state.fences = vec![fence("a", ResetTime::At(NOW + 600_000))];
    assert_eq!(
        chosen(decide_with_context(&request(), &state, NOW, &inputs)),
        "b"
    );
    state.fences.push(fence("b", ResetTime::At(NOW + 600_000)));
    assert!(matches!(
        decide_with_context(&request(), &state, NOW, &inputs).outcome,
        Outcome::Admit(Admission {
            reason: AdmitReason::PaidCredits,
            ..
        })
    ));
    inputs.credits.get_mut("a").unwrap().observed_at_ms = NOW - 15 * 60_000;
    assert!(!matches!(
        decide_with_context(&request(), &state, NOW, &inputs).outcome,
        Outcome::Admit(_)
    ));
}

#[test]
fn credential_probe_preserves_the_paid_credits_classification() {
    let mut state = state(&["a"]);
    state.policy.paid_credits = true;
    state.fences.push(fence("a", ResetTime::At(NOW + 600_000)));
    let mut inputs = AllocationContext::default();
    inputs.credits.insert(
        "a".into(),
        CreditReading {
            observed_at_ms: NOW,
            spendable: true,
            prepaid: false,
        },
    );
    inputs
        .credential_probe_notes
        .insert("credential-a".into(), "fixture probe".into());
    let Outcome::Admit(admission) = decide_with_context(&request(), &state, NOW, &inputs).outcome
    else {
        panic!("the credit balance can serve the exhausted subscription");
    };
    assert_eq!(admission.reason, AdmitReason::CredentialFenceProbe);
    assert!(admission.uses_paid_credits);
    assert!(serde_json::to_value(admission)
        .unwrap()
        .get("uses_paid_credits")
        .is_none());
}

/// A seven-day reading at `used` percent, resetting long after `NOW`.
fn weekly(used: f64) -> QuotaReading {
    let window = QuotaWindow {
        measured_percent: None,
        used_percent: used,
        raw_utilization: None,
        source: ObservationSource::Poll,
        resets_at: ResetTime::At(NOW + 4 * 24 * 3_600_000),
        window_minutes: 10_080,
        window_kind: None,
    };
    QuotaReading {
        observed_at_ms: Some(NOW),
        error_class: None,
        stale: None,
        five_hour: None,
        seven_day: Some(window.clone()),
        general_windows: Some(vec![window]),
        scoped: ScopedList::Missing,
        pool_windows: None,
        unmetered_pools: Vec::new(),
    }
}

fn broca_request() -> AccountRequest {
    let mut request = request();
    request.caller = CallerKind::Broca;
    request
}

fn credit(prepaid: bool) -> CreditReading {
    CreditReading {
        observed_at_ms: NOW,
        spendable: true,
        prepaid,
    }
}

/// Routing's reserve stops a Broca worker a few points short of the weekly
/// limit, and the provider draws prepaid credits only once that limit is
/// reached. With every account held by the reserve, an account with prepaid
/// credits must take the work, or the credits are never used.
#[test]
fn prepaid_credits_carry_work_once_the_reserve_holds_every_account() {
    let mut state = state(&["a", "b", "c"]);
    state.policy.paid_credits = true;
    let accounts = &mut state.roster.as_mut().unwrap().accounts;
    accounts[0].quota = Some(weekly(96.0));
    accounts[1].quota = Some(weekly(95.0));
    accounts[2].quota = Some(weekly(100.0));
    let mut inputs = AllocationContext::default();
    inputs.credits.insert("b".into(), credit(true));

    // Only the Broca floor holds a and b back; with no credits, the floor
    // gives way and the account with the most points left takes the run.
    let without_credits = decide(&broca_request(), &state, NOW);
    match without_credits.outcome {
        Outcome::Admit(admission) => {
            assert_eq!(admission.account_id, "b");
            assert_eq!(admission.reason, AdmitReason::ColdBelowBrocaFloor);
        }
        other => panic!("the Broca floor is a preference, not a wall: {other:?}"),
    }

    let decision = decide_with_context(&broca_request(), &state, NOW, &inputs);
    match decision.outcome {
        Outcome::Admit(admission) => {
            assert_eq!(admission.account_id, "b");
            assert_eq!(admission.reason, AdmitReason::PaidCredits);
        }
        other => panic!("prepaid credits should carry the work: {other:?}"),
    }

    // Metered overage waits for real exhaustion: it never stands in for the
    // reserve, so the run goes to b's own remaining points instead.
    inputs.credits.insert("b".into(), credit(false));
    match decide_with_context(&broca_request(), &state, NOW, &inputs).outcome {
        Outcome::Admit(admission) => {
            assert_eq!(admission.account_id, "b");
            assert_eq!(admission.reason, AdmitReason::ColdBelowBrocaFloor);
        }
        other => panic!("the Broca floor is a preference, not a wall: {other:?}"),
    }

    // Free quota above the reserve still comes first.
    inputs.credits.insert("b".into(), credit(true));
    state.roster.as_mut().unwrap().accounts[0].quota = Some(weekly(50.0));
    let decision = decide_with_context(&broca_request(), &state, NOW, &inputs);
    match decision.outcome {
        Outcome::Admit(admission) => {
            assert_eq!(admission.account_id, "a");
            assert_ne!(admission.reason, AdmitReason::PaidCredits);
        }
        other => panic!("free quota should be used first: {other:?}"),
    }
}

/// Accounts carried by prepaid credits have their quota readings set aside, so
/// their load is counted from the credit reading. An account with a long
/// history of finished admissions must not lose every new conversation to one
/// with a shorter history: only work since the credit reading counts.
#[test]
fn credit_accounts_spread_by_recent_load_not_by_lifetime_history() {
    let mut state = state(&["a", "b"]);
    state.policy.paid_credits = true;
    let accounts = &mut state.roster.as_mut().unwrap().accounts;
    accounts[0].quota = Some(weekly(100.0));
    accounts[1].quota = Some(weekly(100.0));
    let mut inputs = AllocationContext::default();
    inputs.credits.insert("a".into(), credit(true));
    inputs.credits.insert("b".into(), credit(true));
    // Weeks ago, "a" ran far more work than "b". All of it finished long
    // before the credit readings.
    for (account, count) in [("a", 50), ("b", 10)] {
        for _ in 0..count {
            state.admissions.push(AdmissionDemand {
                account_id: account.into(),
                state: AdmissionState::Finished,
                request_bytes: 32_768,
                committed_at_ms: NOW - 20 * 24 * 3_600_000,
            });
        }
    }
    // Since the credit readings, "b" has one run in flight and "a" none.
    state.admissions.push(AdmissionDemand {
        account_id: "b".into(),
        state: AdmissionState::Started,
        request_bytes: 32_768,
        committed_at_ms: NOW,
    });
    let decision = decide_with_context(&broca_request(), &state, NOW, &inputs);
    match decision.outcome {
        Outcome::Admit(admission) => {
            assert_eq!(admission.account_id, "a");
            assert_eq!(admission.reason, AdmitReason::PaidCredits);
        }
        other => panic!("credits should carry the work: {other:?}"),
    }
}

fn reading(used: f64, pool: &str) -> QuotaReading {
    let window = QuotaWindow {
        measured_percent: None,
        used_percent: used,
        raw_utilization: None,
        source: ObservationSource::Poll,
        resets_at: ResetTime::At(NOW + 600_000),
        window_minutes: 300,
        window_kind: None,
    };
    QuotaReading {
        observed_at_ms: Some(NOW),
        error_class: None,
        stale: None,
        five_hour: Some(window.clone()),
        seven_day: None,
        general_windows: Some(vec![window]),
        scoped: ScopedList::Missing,
        pool_windows: Some(vec![PoolWindowReading {
            pool: Some(pool.into()),
            window_minutes: 300,
            used_percent: used,
        }]),
        unmetered_pools: Vec::new(),
    }
}

#[test]
fn soft_quota_exempts_one_account_and_floors_match_the_pool_key() {
    let mut state = state(&["a", "b"]);
    state.roster.as_mut().unwrap().accounts[0].quota = Some(reading(90.0, "p"));
    state.roster.as_mut().unwrap().accounts[1].quota = Some(reading(10.0, "p"));
    state.policy.soft_quota_remaining_percent = Some(20.0);
    assert_eq!(chosen(decide(&request(), &state, NOW)), "b");
    state.roster.as_mut().unwrap().accounts.pop();
    assert_eq!(chosen(decide(&request(), &state, NOW)), "a");
    state.policy.pool_floors = vec![PoolFloor {
        key: PoolKey {
            name: Some("q".into()),
            window_minutes: Some(300),
            scope: PoolScope::EveryModel,
        },
        remaining_percent: 20.0,
    }];
    assert_eq!(chosen(decide(&request(), &state, NOW)), "a");
    state.policy.pool_floors[0].key.name = Some("p".into());
    assert!(matches!(
        decide(&request(), &state, NOW).outcome,
        Outcome::Refuse(_)
    ));
    state.affinity = Some(affinity());
    assert!(
        matches!(decide(&request(), &state, NOW).outcome, Outcome::Refuse(_)),
        "an existing pin cannot bypass an explicit floor"
    );
}

/// Paid credits switch on once every account that could serve this request is
/// out of free quota. An account the request can't use at all (the runner did
/// not offer it, its credential is excluded for this principal, or the
/// concurrency cap already took its credentials away) has
/// no free quota to offer, so it must not keep credits switched off for a
/// usable account.
#[test]
fn an_unusable_sibling_does_not_switch_off_paid_credits() {
    let base = || {
        let mut state = state(&["a", "b"]);
        state.policy.paid_credits = true;
        state.fences = vec![fence("a", ResetTime::Missing)];
        state
    };
    let mut inputs = AllocationContext::default();
    inputs.credits.insert("a".into(), credit(true));
    let on_credits = |decision: Decision, case: &str| match decision.outcome {
        Outcome::Admit(admission) => {
            assert_eq!(admission.account_id, "a", "{case}");
            assert_eq!(admission.reason, AdmitReason::PaidCredits, "{case}");
        }
        other => panic!("{case}: {other:?}"),
    };
    // A healthy sibling the request can use still comes before credits.
    assert_eq!(
        chosen(decide_with_context(&request(), &base(), NOW, &inputs)),
        "b"
    );

    let mut offered_a = request();
    offered_a.candidates = Some(RunnerCandidates {
        view_digest: "runner".into(),
        accounts: vec![CandidateRef {
            account_id: "a".into(),
            credential_id: "credential-a".into(),
        }],
    });
    on_credits(
        decide_with_context(&offered_a, &base(), NOW, &inputs),
        "sibling the runner did not offer",
    );

    let mut excluded = base();
    excluded.principal_exclusions = vec![PrincipalExclusion {
        principal: "runner".into(),
        credential_id: "credential-b".into(),
        runner_view_digest: String::new(),
        roster_view_digest: "vault".into(),
        recorded_at_ms: NOW,
    }];
    on_credits(
        decide_with_context(&request(), &excluded, NOW, &inputs),
        "sibling excluded for this principal",
    );

    let mut capped = base();
    capped.roster.as_mut().unwrap().accounts[1]
        .credentials
        .clear();
    on_credits(
        decide_with_context(&request(), &capped, NOW, &inputs),
        "sibling the concurrency cap emptied",
    );

    // With no usable account at all, credits never switch on by default.
    let mut none = base();
    none.roster.as_mut().unwrap().accounts[0]
        .credentials
        .clear();
    none.roster.as_mut().unwrap().accounts[1]
        .credentials
        .clear();
    assert!(!matches!(
        decide_with_context(&request(), &none, NOW, &inputs).outcome,
        Outcome::Admit(_)
    ));
}

/// A fork runs on its parent's exact account. When that account is out of
/// free quota and its paid credits carry the parent's own requests, the fork
/// must be admitted on the same credits rather than held behind the block.
#[test]
fn a_fork_of_a_parent_on_paid_credits_is_admitted_on_credits() {
    let mut state = state(&["a"]);
    state.policy.paid_credits = true;
    state.fences = vec![fence("a", ResetTime::Missing)];
    state.affinity = Some(affinity());
    let mut inputs = AllocationContext::default();
    inputs.credits.insert("a".into(), credit(true));
    match decide_with_context(&request(), &state, NOW, &inputs).outcome {
        Outcome::Admit(admission) => assert_eq!(admission.reason, AdmitReason::PaidCredits),
        other => panic!("the parent continues on credits: {other:?}"),
    }
    state.affinity = None;
    inputs.fork_parent = Some(policy::ForkParent {
        admission_id: "parent".into(),
        account_id: "a".into(),
        credential_id: "credential-a".into(),
        pin_id: "pin".into(),
        pin_generation: 1,
        blocked_until_ms: None,
    });
    let decision = decide_with_context(&request(), &state, NOW, &inputs);
    match decision.outcome {
        Outcome::Admit(admission) => {
            assert_eq!(admission.account_id, "a");
            assert_eq!(admission.credential_id, "credential-a");
        }
        other => panic!("the fork follows its parent onto credits: {other:?}"),
    }
    // Without credits the same fork still holds on its parent's block.
    inputs.credits.clear();
    assert!(matches!(
        decide_with_context(&request(), &state, NOW, &inputs).outcome,
        Outcome::Hold(_)
    ));
}

/// The setting says "prefer accounts with at least this much left". With every
/// account below it, work goes on where the most is left, and before any
/// credit is paid. A floor set for a pool stays a wall.
#[test]
fn a_soft_floor_that_no_account_clears_does_not_stop_work() {
    let mut state = state(&["a", "b", "c"]);
    state.policy.soft_quota_remaining_percent = Some(20.0);
    let accounts = &mut state.roster.as_mut().unwrap().accounts;
    for (account, used) in accounts.iter_mut().zip([90.0, 84.0, 100.0]) {
        account.quota = Some(weekly(used));
    }
    let mut inputs = AllocationContext::default();
    inputs.credits.insert("c".into(), credit(true));
    let admitted = |decision: Decision| match decision.outcome {
        Outcome::Admit(admission) => (
            admission.account_id,
            admission.reason,
            admission.uses_paid_credits,
        ),
        other => panic!("{other:?}"),
    };
    for request in [request(), broca_request()] {
        assert_eq!(
            admitted(decide_with_context(&request, &state, NOW, &inputs)),
            ("b".into(), AdmitReason::ColdBelowSoftFloor, false),
        );
    }
    // An account that leaves the preferred share still comes first.
    state.roster.as_mut().unwrap().accounts[0].quota = Some(weekly(79.0));
    assert_eq!(
        admitted(decide_with_context(&request(), &state, NOW, &inputs)),
        ("a".into(), AdmitReason::ColdScored, false),
    );
    // The same share as a floor closes both accounts, so credit may pay.
    state.roster.as_mut().unwrap().accounts[0].quota = Some(weekly(90.0));
    state.policy.pool_floors = vec![PoolFloor {
        key: PoolKey::general(GeneralWindow::SevenDay),
        remaining_percent: 20.0,
    }];
    assert_eq!(
        admitted(decide_with_context(&request(), &state, NOW, &inputs)),
        ("c".into(), AdmitReason::PaidCredits, true),
    );
}

fn unmeasured(used: f64, resets_at: ResetTime) -> QuotaReading {
    let mut reading = weekly(used);
    reading.observed_at_ms = Some(NOW - 2 * 3_600_000);
    reading.general_windows.as_mut().unwrap()[0].resets_at = resets_at;
    reading.seven_day.as_mut().unwrap().resets_at = resets_at;
    reading
}

fn outcome(decision: &Decision) -> Result<(&str, AdmitReason), RefusalCode> {
    match &decision.outcome {
        Outcome::Admit(admission) => Ok((admission.account_id.as_str(), admission.reason)),
        Outcome::Refuse(refusal) => Err(refusal.code),
        Outcome::Hold(hold) => panic!("{hold:?}"),
    }
}

/// Usage Limits being away must not stop work: an account that nobody can
/// measure serves after every measured one and before paid credit. What its
/// last reading proves until the reset still holds.
#[test]
fn an_unmeasured_account_is_the_last_resort_before_credit() {
    let ahead = ResetTime::At(NOW + 3_600_000);
    let passed = ResetTime::At(NOW - 60_000);
    let mut paid = weekly(100.0);
    paid.observed_at_ms = Some(NOW);
    let mut inputs = AllocationContext::default();
    inputs.credits.insert("a".into(), credit(true));
    let with = |a: Option<QuotaReading>, b: Option<QuotaReading>| {
        let mut state = state(&["a", "b"]);
        state.policy.paid_credits = true;
        let accounts = &mut state.roster.as_mut().unwrap().accounts;
        accounts[0].quota = a;
        accounts[1].quota = b;
        state
    };
    let error = |class: &str| {
        let mut reading = weekly(0.0);
        reading.error_class = Some(class.into());
        reading.seven_day = None;
        reading.general_windows = Some(Vec::new());
        reading
    };
    let ahead_of_the_clock = {
        let mut reading = weekly(40.0);
        reading.observed_at_ms = Some(NOW + 3_600_000);
        reading
    };
    use AdmitReason::{ColdScored, ColdUnmeasured, PaidCredits};
    for (name, b, expected) in [
        (
            "old, with room",
            unmeasured(40.0, ahead),
            ("b", ColdUnmeasured),
        ),
        ("old, used up", unmeasured(100.0, ahead), ("a", PaidCredits)),
        (
            "old, inside the reserve",
            unmeasured(99.5, ahead),
            ("a", PaidCredits),
        ),
        (
            "old, used up, reset since",
            unmeasured(100.0, passed),
            ("b", ColdUnmeasured),
        ),
        (
            "old, used up, no reset stated",
            unmeasured(100.0, ResetTime::Missing),
            ("a", PaidCredits),
        ),
        (
            "from ahead of the clock",
            ahead_of_the_clock,
            ("b", ColdUnmeasured),
        ),
        (
            "can't be decoded",
            error("decode_failed"),
            ("b", ColdUnmeasured),
        ),
        (
            "sign-in refused",
            error("credential_unusable"),
            ("a", PaidCredits),
        ),
        (
            "fresh, reset since",
            {
                let mut reading = weekly(100.0);
                reading.general_windows.as_mut().unwrap()[0].resets_at = passed;
                reading
            },
            ("b", ColdScored),
        ),
    ] {
        let state = with(Some(paid.clone()), Some(b));
        let decision = decide_with_context(&request(), &state, NOW, &inputs);
        assert_eq!(outcome(&decision), Ok(expected), "{name}: {decision:?}");
    }
    // Measured accounts come first, one without any reading included.
    for a in [Some(weekly(98.0)), None] {
        let state = with(a, Some(unmeasured(0.0, ahead)));
        assert_eq!(
            outcome(&decide_with_context(&request(), &state, NOW, &inputs)),
            Ok(("a", ColdScored))
        );
    }
    // Among unmeasured ones, the most room by what is still known.
    let state = with(Some(unmeasured(70.0, ahead)), Some(unmeasured(60.0, ahead)));
    assert_eq!(
        outcome(&decide_with_context(&request(), &state, NOW, &inputs)),
        Ok(("b", ColdUnmeasured))
    );
    // Without credit, a known limit still refuses, and so does a floor.
    let state = with(
        Some(unmeasured(100.0, ahead)),
        Some(unmeasured(100.0, ahead)),
    );
    assert_eq!(
        outcome(&decide(&request(), &state, NOW)),
        Err(RefusalCode::AccountQuotaUnknown)
    );
    let mut state = with(None, Some(unmeasured(85.0, ahead)));
    state.roster.as_mut().unwrap().accounts.remove(0);
    state.policy.pool_floors = vec![PoolFloor {
        key: PoolKey::general(GeneralWindow::SevenDay),
        remaining_percent: 20.0,
    }];
    assert_eq!(
        outcome(&decide(&request(), &state, NOW)),
        Err(RefusalCode::AccountQuotaUnknown)
    );
}

/// Paid credit is for when no plan can do the job. An account that is only
/// paused gives its free quota back by itself, so the request waits for it.
#[test]
fn a_pause_of_a_free_account_does_not_open_paid_credit() {
    let mut state = state(&["a", "b"]);
    state.policy.paid_credits = true;
    let mut inputs = AllocationContext::default();
    inputs.credits.insert("a".into(), credit(true));
    inputs.route_fenced.insert("b".into());
    inputs.pauses.insert("b".into(), NOW + 240_000);
    let with = |state: &mut AllocatorState, used: Option<QuotaReading>| {
        let accounts = &mut state.roster.as_mut().unwrap().accounts;
        accounts[0].quota = Some(weekly(100.0));
        accounts[1].quota = used;
    };
    for free in [
        Some(weekly(10.0)),
        None,
        Some(unmeasured(40.0, ResetTime::At(NOW + 3_600_000))),
    ] {
        with(&mut state, free);
        let decision = decide_with_context(&request(), &state, NOW, &inputs);
        assert!(
            !matches!(decision.outcome, Outcome::Admit(_)),
            "{decision:?}"
        );
        assert_eq!(decision.explanation.free_again_at_ms, Some(NOW + 240_000));
    }
    // The paused account has nothing free either, or lost its login for good.
    with(&mut state, Some(weekly(100.0)));
    assert_eq!(
        outcome(&decide_with_context(&request(), &state, NOW, &inputs)),
        Ok(("a", AdmitReason::PaidCredits))
    );
    with(&mut state, Some(weekly(10.0)));
    state.roster.as_mut().unwrap().accounts[1].credentials[0].needs_reauth = true;
    assert_eq!(
        outcome(&decide_with_context(&request(), &state, NOW, &inputs)),
        Ok(("a", AdmitReason::PaidCredits))
    );
}

/// A conversation that charges credit is always marked, so spending is checked,
/// and its next run goes back to a plan that has room.
#[test]
fn a_conversation_on_credit_is_marked_and_returns_to_a_free_plan() {
    let mut state = state(&["a", "b"]);
    state.policy.paid_credits = true;
    state.affinity = Some(affinity());
    let accounts = &mut state.roster.as_mut().unwrap().accounts;
    accounts[0].quota = Some(weekly(100.0));
    accounts[1].quota = Some(weekly(10.0));
    let mut inputs = AllocationContext::default();
    inputs.credits.insert("a".into(), credit(true));
    let placed = |state: &AllocatorState, inputs: &AllocationContext| {
        let decision = decide_with_context(&request(), state, NOW, inputs);
        match decision.outcome {
            Outcome::Admit(admission) => (
                admission.account_id,
                admission.reason,
                admission.uses_paid_credits,
            ),
            other => panic!("{other:?}"),
        }
    };
    use AdmitReason::{ColdScored, PaidCredits, StickyHit};
    inputs.mid_run = true;
    assert_eq!(placed(&state, &inputs), ("a".into(), StickyHit, true));
    inputs.mid_run = false;
    assert_eq!(placed(&state, &inputs), ("b".into(), ColdScored, false));
    // When the spending limit refuses the credit, the plan takes over at once.
    inputs.mid_run = true;
    inputs.plans_only = true;
    assert_eq!(placed(&state, &inputs), ("b".into(), ColdScored, false));
    inputs.plans_only = false;
    inputs.mid_run = false;
    // Without a plan that has room, it stays and pays.
    state.roster.as_mut().unwrap().accounts[1].quota = Some(weekly(100.0));
    assert_eq!(placed(&state, &inputs), ("a".into(), PaidCredits, true));
    // Without credit to charge, a full reading alone moves nothing.
    inputs.credits.clear();
    state.roster.as_mut().unwrap().accounts[1].quota = Some(weekly(10.0));
    assert_eq!(placed(&state, &inputs), ("a".into(), StickyHit, false));
}

/// With credit switched off nobody's next run stays where it is charged. What
/// already runs there goes on, and is still marked as paid.
#[test]
fn without_paid_credits_a_next_run_leaves_the_account_that_charges_them() {
    use AccountStrategy::{Hybrid, Ordered, RoundRobin, Sticky};
    for strategy in [Sticky, Hybrid, Ordered, RoundRobin] {
        for age in [0, 16 * 60_000] {
            let mut state = state(&["a", "b"]);
            state.policy.paid_credits = false;
            state.policy.strategy = strategy;
            state.affinity = Some(affinity());
            let accounts = &mut state.roster.as_mut().unwrap().accounts;
            accounts[0].quota = Some(weekly(100.0));
            accounts[1].quota = Some(weekly(10.0));
            let mut inputs = AllocationContext::default();
            inputs.credits.insert("a".into(), credit(true));
            inputs.credits.get_mut("a").unwrap().observed_at_ms = NOW - age;
            let case = format!("{strategy:?}, {age}");
            let decide = |state: &AllocatorState, inputs: &AllocationContext| {
                decide_with_context(&request(), state, NOW, inputs)
            };
            assert_eq!(chosen(decide(&state, &inputs)), "b", "{case}");

            let mut running = AllocationContext {
                renewal: true,
                mid_run: true,
                ..inputs.clone()
            };
            let paid = |decision: Decision| match decision.outcome {
                Outcome::Admit(admission) => (admission.account_id, admission.uses_paid_credits),
                other => panic!("{case}: {other:?}"),
            };
            assert_eq!(paid(decide(&state, &running)), ("a".into(), true));
            running.renewal = false;
            if matches!(strategy, Sticky | Hybrid) {
                assert_eq!(paid(decide(&state, &running)), ("a".into(), true));
            }

            state.roster.as_mut().unwrap().accounts[1].quota = Some(weekly(100.0));
            state.affinity = None;
            let new_work = decide(&state, &inputs);
            state.affinity = Some(affinity());
            let refused = decide(&state, &inputs);
            assert!(
                matches!(&refused.outcome, Outcome::Refuse(refusal)
                    if refusal.retry_after_s.unwrap() * 1_000 > 86_400_000),
                "{case}: {refused:?}"
            );
            assert_eq!(refused.outcome, new_work.outcome, "{case}");
        }
    }
    // An older value never opens credit, but still says that this one pays.
    let mut state = state(&["a"]);
    state.policy.paid_credits = true;
    state.roster.as_mut().unwrap().accounts[0].quota = Some(weekly(100.0));
    let mut inputs = AllocationContext::default();
    inputs.older_credit.insert("a".into(), None);
    assert!(matches!(
        decide_with_context(&request(), &state, NOW, &inputs).outcome,
        Outcome::Refuse(_)
    ));
    state.affinity = Some(affinity());
    assert!(matches!(
        decide_with_context(&request(), &state, NOW, &inputs).outcome,
        Outcome::Admit(Admission {
            uses_paid_credits: true,
            ..
        })
    ));
}

fn finished_long_ago(account: &str, count: i64) -> Vec<AdmissionDemand> {
    (1..=count)
        .map(|n| AdmissionDemand {
            account_id: account.into(),
            state: AdmissionState::Finished,
            request_bytes: 4_096,
            committed_at_ms: NOW - RECENT_WORK_MS - n * 600_000,
        })
        .collect()
}

/// A key or account that was just added must share new work with the old ones.
/// With their whole history counted, it got every new conversation until it
/// had caught up with weeks of work.
#[test]
fn a_new_account_shares_new_work_with_a_long_used_one() {
    for strategy in [
        AccountStrategy::Sticky,
        AccountStrategy::RoundRobin,
        AccountStrategy::Hybrid,
    ] {
        let mut state = state(&["a", "b"]);
        state.policy.strategy = strategy;
        state.admissions = finished_long_ago("a", 1_000);
        let mut served = std::collections::BTreeMap::<String, usize>::new();
        for n in 0..10 {
            let account = chosen(decide(&request(), &state, NOW + n));
            *served.entry(account.clone()).or_default() += 1;
            state.admissions.push(AdmissionDemand {
                account_id: account,
                state: AdmissionState::Finished,
                request_bytes: 4_096,
                committed_at_ms: NOW + n,
            });
        }
        assert_eq!(
            served,
            [("a".into(), 5), ("b".into(), 5)].into(),
            "{strategy:?}"
        );
    }
}

/// `round_robin` and `hybrid` look at runs in progress, not at how much an
/// account ever did.
#[test]
fn work_spreads_by_runs_in_progress_then_by_the_longest_rest() {
    for strategy in [AccountStrategy::RoundRobin, AccountStrategy::Hybrid] {
        let mut state = state(&["a", "b", "c"]);
        state.policy.strategy = strategy;
        let mut inputs = AllocationContext::default();
        let runs = |in_progress, last_admitted_ms| AccountRuns {
            in_progress,
            last_admitted_ms,
        };
        for (a, b, c, expected) in [
            (
                runs(1, Some(NOW - 9)),
                runs(0, Some(NOW - 1)),
                runs(2, None),
                "b",
            ),
            (
                runs(1, Some(NOW - 1)),
                runs(1, Some(NOW - 9)),
                runs(1, Some(NOW - 5)),
                "b",
            ),
            (
                runs(0, Some(NOW - 9)),
                runs(0, Some(NOW - 9)),
                runs(0, None),
                "c",
            ),
            (runs(0, None), runs(0, None), runs(0, None), "a"),
        ] {
            inputs.runs = [("a", a), ("b", b), ("c", c)]
                .map(|(id, runs)| (id.to_owned(), runs))
                .into();
            assert_eq!(
                chosen(decide_with_context(&request(), &state, NOW, &inputs)),
                expected,
                "{strategy:?} {a:?} {b:?} {c:?}"
            );
        }
    }
}

/// The wait of a refusal ends when a window that blocks resets, not when any
/// window does.
#[test]
fn a_refusal_waits_for_the_window_that_blocks() {
    const DAY: i64 = 24 * 3_600_000;
    let mut state = state(&["a"]);
    let reading = |observed_at_ms| {
        let mut reading = weekly(100.0);
        reading.observed_at_ms = Some(observed_at_ms);
        let mut week = reading.seven_day.take().unwrap();
        week.resets_at = ResetTime::At(NOW + DAY);
        let five_hours = QuotaWindow {
            used_percent: 20.0,
            resets_at: ResetTime::At(NOW + 300_000),
            window_minutes: 300,
            ..week.clone()
        };
        reading.general_windows = Some(vec![five_hours.clone(), week.clone()]);
        (reading.five_hour, reading.seven_day) = (Some(five_hours), Some(week));
        reading
    };
    let margin = state.policy.pool_retry_margin_s;
    state.roster.as_mut().unwrap().accounts[0].quota = Some(reading(NOW - 1_000));
    let refusal = decide(&request(), &state, NOW);
    let refusal = refusal.refusal().unwrap();
    assert_eq!(refusal.code, RefusalCode::AccountPoolReserveLimited);
    assert_eq!(refusal.retry_after_s, Some(86_400 + margin));
}

/// Accounts "a", "b" and so on with these uses of the week, tried in this
/// order, and a request that may not use the last 15 percent.
fn kept_share(uses: &[f64]) -> (AllocatorState, AllocationContext) {
    let ids = ["a", "b", "c"];
    let mut state = state(&ids[..uses.len()]);
    state.policy.strategy = AccountStrategy::Ordered;
    state.policy.account_order = ids.iter().map(|id| id.to_string()).collect();
    let accounts = &mut state.roster.as_mut().unwrap().accounts;
    for (account, used) in accounts.iter_mut().zip(uses) {
        account.quota = Some(weekly(*used));
    }
    let context = AllocationContext {
        keep_free_percent: 15.0,
        ..Default::default()
    };
    (state, context)
}

fn reserve_limited(decision: &Decision) {
    let Outcome::Refuse(refusal) = &decision.outcome else {
        panic!("{decision:?}");
    };
    assert_eq!(refusal.code, RefusalCode::AccountPoolReserveLimited);
}

#[test]
fn the_kept_share_closes_each_account_to_new_work() {
    for (used, account) in [(84.9, "a"), (85.0, "b"), (91.0, "b")] {
        let (state, context) = kept_share(&[used, 40.0]);
        let decision = decide_with_context(&request(), &state, NOW, &context);
        assert_eq!(chosen(decision), account, "{used}");
        assert_eq!(chosen(decide(&request(), &state, NOW)), "a", "{used}");
    }
}

#[test]
fn an_explanation_tells_the_kept_share_from_routings_reserve() {
    let (state, context) = kept_share(&[91.0, 99.5]);
    let decision = decide_with_context(&request(), &state, NOW, &context);
    reserve_limited(&decision);
    for (account, kept) in [("a", Some(15.0)), ("b", None)] {
        let note = decision.account_note(account).unwrap();
        assert_eq!(
            note.exclusions,
            [ExclusionReason::BelowReserve {
                windows: vec![ApplicableWindow::SevenDay]
            }]
        );
        assert_eq!(note.keep_free_percent, kept, "{account}");
    }
}

/// The plan has quota left, so that a part of it is kept is no reason to pay.
#[test]
fn the_kept_share_never_brings_in_bought_credit() {
    // The account beside it is inside the share, too, or used up.
    for other in [88.0, 99.5, 100.0] {
        let (state, mut context) = kept_share(&[91.0, other]);
        for account in ["a", "b"] {
            context.credits.insert(account.into(), credit(true));
        }
        reserve_limited(&decide_with_context(&request(), &state, NOW, &context));
    }
    // With every plan used up, credit carries this work like any other.
    let (state, mut context) = kept_share(&[100.0, 100.0]);
    context.credits.insert("b".into(), credit(true));
    let decision = decide_with_context(&request(), &state, NOW, &context);
    assert_eq!(
        decision.admission().unwrap().reason,
        AdmitReason::PaidCredits
    );
}

#[test]
fn a_conversation_stays_on_its_account_inside_the_kept_share() {
    let (mut state, mut context) = kept_share(&[91.0, 40.0]);
    state.affinity = Some(affinity());
    let ordered =
        |context: &AllocationContext| chosen(decide_with_context(&request(), &state, NOW, context));
    assert_eq!(ordered(&context), "a");
    context.mid_run = true;
    assert_eq!(ordered(&context), "a");
    context.mid_run = false;
    state.policy.strategy = AccountStrategy::Sticky;
    let decision = decide_with_context(&request(), &state, NOW, &context);
    assert_eq!(chosen(decision), "a");
}

#[test]
fn work_that_has_begun_uses_the_kept_share_last() {
    let finishing = |uses: &[f64]| {
        let (state, mut context) = kept_share(uses);
        context.finishes_work = true;
        decide_with_context(&request(), &state, NOW, &context)
    };
    assert_eq!(chosen(finishing(&[91.0, 40.0])), "b");
    assert_eq!(chosen(finishing(&[91.0, 100.0])), "a");
    // Routing's own reserve still holds.
    reserve_limited(&finishing(&[99.5, 100.0]));
}

#[test]
fn an_old_reading_inside_the_kept_share_closes_its_account_until_the_reset() {
    let decision = |used, reset| {
        let (mut state, context) = kept_share(&[used]);
        let account = &mut state.roster.as_mut().unwrap().accounts[0];
        let quota = account.quota.as_mut().unwrap();
        quota.observed_at_ms = Some(NOW - 6 * 3_600_000);
        quota.general_windows.as_mut().unwrap()[0].resets_at = ResetTime::At(reset);
        decide_with_context(&request(), &state, NOW, &context)
    };
    let ahead = NOW + 3_600_000;
    assert_eq!(chosen(decision(40.0, ahead)), "a");
    reserve_limited(&decision(91.0, ahead));
    assert_eq!(chosen(decision(91.0, NOW - 1)), "a");
}

#[test]
fn a_login_named_for_a_new_conversation_leaves_the_kept_share() {
    let (state, context) = kept_share(&[91.0, 40.0]);
    let mut request = request();
    request.preferred_existing_account = Some(AccountRef::AccountId("a".into()));
    let decision = decide_with_context(&request, &state, NOW, &context);
    assert!(matches!(
        decision.explanation.import,
        Some(ImportNote::Rejected { .. })
    ));
    assert_eq!(chosen(decision), "b");
}
