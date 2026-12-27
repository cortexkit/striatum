//! One test per rule by which `striatum_core::accounts::decide` places a
//! conversation, plus the reply codes for pools emptied by model reach or
//! runner-candidate narrowing.

#[path = "../accounts_support/mod.rs"]
mod accounts_support;

use accounts_support::*;
use striatum_core::accounts::{
    decide, AccountRef, AccountRequest, AdmissionState, AdmitReason, AffinityNote, AffinityOutcome,
    AgeBand, ApplicableWindow, CallerKind, CredentialRecord, Decision, ExclusionReason, FenceScope,
    GeneralWindow, HoldBasis, ImportNote, InvalidationReason, ModelFamily, ModelReach,
    OperatorOverride, OverrideNote, PoolKey, PreviousPin, PrincipalExclusion, RefusalCode,
    RequestedAccountIgnored, RequestedAccountNote, ResetTime, ScopedList, ScopedListState,
    ScopedWindow, StaleDisclosure,
};

fn admitted(decision: &Decision) -> &str {
    &decision
        .admission()
        .unwrap_or_else(|| panic!("expected admission, got {:?}", decision.outcome))
        .account_id
}

fn refused(decision: &Decision) -> RefusalCode {
    decision
        .refusal()
        .unwrap_or_else(|| panic!("expected refusal, got {:?}", decision.outcome))
        .code
}

fn exclusions<'a>(decision: &'a Decision, account: &str) -> &'a [ExclusionReason] {
    &decision
        .account_note(account)
        .expect("account note")
        .exclusions
}

fn invalidated(decision: &Decision) -> InvalidationReason {
    match &decision.explanation.affinity {
        AffinityNote::Invalidated { reason, .. } => reason.clone(),
        other => panic!("expected invalidated affinity, got {other:?}"),
    }
}

// ---- step 1 and the precedence table -----------------------------------

#[test]
fn unsupported_provider_is_account_selection_unsupported() {
    let mut req = request();
    req.provider = "google".into();
    let decision = decide(
        &req,
        &state(vec![account("acct-a", Some(reading(10.0, 10.0)))]),
        NOW,
    );
    assert_eq!(refused(&decision), RefusalCode::AccountSelectionUnsupported);
    assert!(!decision.refusal().unwrap().retryable);
}

#[test]
fn the_provider_is_normalized_and_the_model_is_kept_as_named() {
    let mut req = request();
    req.provider = " Anthropic ".into();
    req.model = "Claude-Opus-5-5".into();
    req.affinity_model = "Claude-Opus-5-5".into();
    let decision = decide(
        &req,
        &state(vec![account("acct-a", Some(reading(10.0, 10.0)))]),
        NOW,
    );
    assert_eq!(admitted(&decision), "acct-a");
    assert_eq!(decision.explanation.family, ModelFamily::Opus);
    assert_eq!(decision.explanation.model, "Claude-Opus-5-5");
}

#[test]
fn operator_override_beats_affinity_and_scoring() {
    let mut st = state(vec![
        account("acct-a", Some(reading(10.0, 10.0))),
        account("acct-b", Some(reading(80.0, 80.0))),
    ]);
    st.affinity = Some(affinity("acct-a", "claude-sonnet-5", 3));
    st.operator_override = Some(OperatorOverride {
        target: AccountRef::AccountId("acct-b".into()),
    });
    let decision = decide(&request(), &st, NOW);
    let admission = decision.admission().unwrap();
    assert_eq!(admission.account_id, "acct-b");
    assert_eq!(admission.reason, AdmitReason::OperatorOverride);
    assert_eq!(
        admission.affinity,
        AffinityOutcome::New {
            previous: Some(PreviousPin {
                pin_id: "pin-acct-a".into(),
                account_id: "acct-a".into(),
                credential_id: credential_id("acct-a"),
                pin_generation: 3,
            }),
            pin_generation: 4,
        }
    );
    assert_eq!(invalidated(&decision), InvalidationReason::OperatorOverride);
}

#[test]
fn operator_override_admits_unknown_or_below_reserve_quota() {
    let mut st = state(vec![
        account("acct-a", Some(reading(10.0, 10.0))),
        account("acct-b", None),
    ]);
    st.operator_override = Some(OperatorOverride {
        target: AccountRef::CredentialId(credential_id("acct-b")),
    });
    let decision = decide(&request(), &st, NOW);
    let admission = decision.admission().unwrap();
    assert_eq!(admission.account_id, "acct-b");
    assert_eq!(admission.reason, AdmitReason::OperatorOverrideUnknownQuota);

    let mut st = state(vec![account("acct-b", Some(reading(10.0, 99.5)))]);
    st.operator_override = Some(OperatorOverride {
        target: AccountRef::AccountId("acct-b".into()),
    });
    let decision = decide(&request(), &st, NOW);
    assert_eq!(
        decision.admission().unwrap().reason,
        AdmitReason::OperatorOverride
    );
}

/// The override fails visibly with the code its hard filter implies and never
/// picks another account.
#[test]
fn operator_override_failing_a_hard_filter_refuses_with_that_filters_code() {
    let base = || {
        let mut st = state(vec![
            account("acct-a", Some(reading(10.0, 10.0))),
            account("acct-b", Some(reading(10.0, 10.0))),
        ]);
        st.operator_override = Some(OperatorOverride {
            target: AccountRef::AccountId("acct-b".into()),
        });
        st
    };
    let check = |st: &striatum_core::accounts::AllocatorState,
                 req: &striatum_core::accounts::AccountRequest,
                 code| {
        let decision = decide(req, st, NOW);
        assert_eq!(refused(&decision), code);
        assert!(matches!(
            decision.explanation.operator_override,
            Some(OverrideNote::Rejected { .. })
        ));
    };
    // Model reach.
    let mut st = base();
    st.roster.as_mut().unwrap().accounts[1].model_reach =
        ModelReach::Only(vec!["claude-opus-5-5".into()]);
    check(&st, &request(), RefusalCode::AccountSelectionUnsupported);
    // Runner candidacy.
    let mut req = request();
    req.candidates = Some(candidates(&["acct-a"]));
    check(&base(), &req, RefusalCode::AccountSelectionUnavailable);
    // Refused for this principal.
    let mut st = base();
    st.principal_exclusions.push(PrincipalExclusion {
        principal: request().principal,
        credential_id: credential_id("acct-b"),
        runner_view_digest: "runner-view-1".into(),
        roster_view_digest: "roster-1".into(),
        recorded_at_ms: NOW - MINUTE,
    });
    check(&st, &request(), RefusalCode::AccountNotAuthorized);
    // Re-auth.
    let mut st = base();
    st.roster.as_mut().unwrap().accounts[1].credentials[0].needs_reauth = true;
    check(&st, &request(), RefusalCode::AccountReauthRequired);
    // Confirmed fence.
    let mut st = base();
    st.fences.push(fence(
        "acct-b",
        FenceScope::General(GeneralWindow::SevenDay),
        ResetTime::At(NOW + HOUR),
    ));
    check(&st, &request(), RefusalCode::AccountPoolExhausted);
    // Not in routing's roster.
    let mut st = base();
    st.operator_override = Some(OperatorOverride {
        target: AccountRef::AccountId("acct-missing".into()),
    });
    check(&st, &request(), RefusalCode::AccountSelectionUnavailable);
}

#[test]
fn requested_account_needs_a_grant_and_a_score_within_factor_two() {
    let accounts = |b_seven: f64| {
        state(vec![
            account("acct-a", Some(reading(10.0, 10.0))),
            account("acct-b", Some(reading(10.0, b_seven))),
        ])
    };
    let mut req = request();
    req.requested_account = Some(AccountRef::AccountId("acct-b".into()));

    let decision = decide(&req, &accounts(40.0), NOW);
    assert_eq!(admitted(&decision), "acct-a");
    assert_eq!(
        decision.explanation.requested_account,
        Some(RequestedAccountNote::Ignored {
            reason: RequestedAccountIgnored::NotGranted
        })
    );

    let granted = |b_seven| {
        let mut st = accounts(b_seven);
        st.policy.account_request_principals = vec![request().principal];
        st
    };
    // 7d at 40% scores 89/59 = 1.51 times the best: within the factor.
    let decision = decide(&req, &granted(40.0), NOW);
    assert_eq!(admitted(&decision), "acct-b");
    assert_eq!(
        decision.admission().unwrap().reason,
        AdmitReason::RequestedAccount
    );
    // 7d at 70% scores 89/29 = 3.07 times the best: outside it.
    let decision = decide(&req, &granted(70.0), NOW);
    assert_eq!(admitted(&decision), "acct-a");
    assert_eq!(
        decision.explanation.requested_account,
        Some(RequestedAccountNote::Ignored {
            reason: RequestedAccountIgnored::OutsideFactor
        })
    );
}

#[test]
fn preferred_existing_account_import_is_validated_once_and_never_beats_affinity() {
    let pool = || {
        state(vec![
            account("acct-a", Some(reading(10.0, 10.0))),
            account("acct-b", Some(reading(50.0, 50.0))),
        ])
    };
    let mut req = request();
    req.preferred_existing_account = Some(AccountRef::AccountId("acct-b".into()));

    let decision = decide(&req, &pool(), NOW);
    let admission = decision.admission().unwrap();
    assert_eq!(admission.account_id, "acct-b");
    assert_eq!(admission.reason, AdmitReason::ImportedAffinity);
    assert_eq!(
        admission.affinity,
        AffinityOutcome::New {
            previous: None,
            pin_generation: 1
        }
    );

    let mut st = pool();
    st.roster.as_mut().unwrap().accounts[1].credentials[0].needs_reauth = true;
    let decision = decide(&req, &st, NOW);
    assert_eq!(admitted(&decision), "acct-a");
    assert_eq!(
        decision.explanation.import,
        Some(ImportNote::Rejected {
            reasons: vec![ExclusionReason::ReauthRequired],
            not_in_roster: false
        })
    );

    // Step 3 applies too: a reading in the excluded age band is rejected.
    let mut st = pool();
    st.roster.as_mut().unwrap().accounts[1]
        .quota
        .as_mut()
        .unwrap()
        .observed_at_ms = Some(NOW - 25 * MINUTE);
    let decision = decide(&req, &st, NOW);
    assert_eq!(admitted(&decision), "acct-a");
    assert!(matches!(
        decision.explanation.import,
        Some(ImportNote::Rejected { .. })
    ));

    let mut st = pool();
    st.affinity = Some(affinity("acct-a", "claude-sonnet-5", 2));
    let decision = decide(&req, &st, NOW);
    assert_eq!(decision.admission().unwrap().reason, AdmitReason::StickyHit);
    assert_eq!(decision.explanation.import, None);
}

// ---- step 2: affinity ----------------------------------------------------

/// Break-it target: a better percentage elsewhere, a reading below the
/// reserve, or a stale reading is not a migration reason.
#[test]
fn affinity_is_retained_despite_better_score_below_reserve_or_stale_reading() {
    let mut st = state(vec![
        account("acct-a", Some(reading(50.0, 50.0))),
        account("acct-b", Some(reading(0.0, 0.0))),
    ]);
    st.affinity = Some(affinity("acct-a", "claude-sonnet-5", 3));
    let decision = decide(&request(), &st, NOW);
    let admission = decision.admission().unwrap();
    assert_eq!(admission.account_id, "acct-a");
    assert_eq!(admission.reason, AdmitReason::StickyHit);
    assert_eq!(
        admission.affinity,
        AffinityOutcome::Retained {
            pin_id: "pin-acct-a".into(),
            pin_generation: 3
        }
    );

    // Below the reserve (99.5% used), and the Broca floor never moves an
    // established conversation either.
    st.roster.as_mut().unwrap().accounts[0].quota = Some(reading(10.0, 99.5));
    let mut broca = request();
    broca.caller = CallerKind::Broca;
    let decision = decide(&broca, &st, NOW);
    assert_eq!(decision.admission().unwrap().reason, AdmitReason::StickyHit);
    assert_eq!(admitted(&decision), "acct-a");

    // Stale: a 100% reading in the excluded band is not fresh, so the
    // conversation stays, with the degraded reason recorded.
    let mut stale = reading(10.0, 100.0);
    stale.observed_at_ms = Some(NOW - 30 * MINUTE);
    st.roster.as_mut().unwrap().accounts[0].quota = Some(stale);
    let decision = decide(&request(), &st, NOW);
    assert_eq!(admitted(&decision), "acct-a");
    let AffinityNote::Retained { degraded, .. } = &decision.explanation.affinity else {
        panic!("{:?}", decision.explanation.affinity);
    };
    assert!(matches!(
        degraded[..],
        [ExclusionReason::AgeExcluded { .. }]
    ));

    // In the discounted band a 100% reading is not fresh either: retained.
    let mut discounted = reading(10.0, 100.0);
    discounted.observed_at_ms = Some(NOW - 6 * MINUTE);
    st.roster.as_mut().unwrap().accounts[0].quota = Some(discounted);
    let decision = decide(&request(), &st, NOW);
    assert_eq!(decision.admission().unwrap().reason, AdmitReason::StickyHit);
    assert_eq!(admitted(&decision), "acct-a");
}

#[test]
fn user_model_change_is_cold_work_with_a_new_generation() {
    let mut st = state(vec![account("acct-a", Some(reading(10.0, 10.0)))]);
    st.affinity = Some(affinity("acct-a", "claude-opus-5-5", 3));
    let decision = decide(&request(), &st, NOW);
    assert_eq!(invalidated(&decision), InvalidationReason::UserModelChange);
    let admission = decision.admission().unwrap();
    assert_eq!(admission.reason, AdmitReason::ColdScored);
    assert!(matches!(
        admission.affinity,
        AffinityOutcome::New {
            pin_generation: 4,
            ..
        }
    ));
}

#[test]
fn internal_safety_recovery_keeps_the_affinity_model() {
    let mut st = state(vec![account("acct-a", Some(reading(10.0, 10.0)))]);
    st.affinity = Some(affinity("acct-a", "claude-fable-5-1", 3));
    let mut req = with_model(request(), "claude-fable-5-1");
    req.model = "claude-opus-5-5".into();
    req.via_safety_recovery = true;
    let decision = decide(&req, &st, NOW);
    assert_eq!(decision.admission().unwrap().reason, AdmitReason::StickyHit);
    assert!(!decision.explanation.direct_opus);
}

#[test]
fn idle_expiry_invalidates_unless_a_lease_is_active() {
    let mut st = state(vec![account("acct-a", Some(reading(10.0, 10.0)))]);
    let mut expired = affinity("acct-a", "claude-sonnet-5", 3);
    expired.expires_at_ms = NOW;
    st.affinity = Some(expired.clone());
    let decision = decide(&request(), &st, NOW);
    assert_eq!(invalidated(&decision), InvalidationReason::IdleExpired);

    expired.lease_active = true;
    st.affinity = Some(expired);
    let decision = decide(&request(), &st, NOW);
    assert_eq!(decision.admission().unwrap().reason, AdmitReason::StickyHit);
}

#[test]
fn fresh_full_band_reading_at_100_on_seven_day_retains_without_a_fence() {
    let mut full = reading(10.0, 100.0);
    full.observed_at_ms = Some(NOW - MINUTE);
    let mut st = state(vec![
        account("acct-a", Some(full)),
        account("acct-b", Some(reading(10.0, 10.0))),
    ]);
    st.affinity = Some(affinity("acct-a", "claude-sonnet-5", 3));
    let decision = decide(&request(), &st, NOW);
    assert_eq!(admitted(&decision), "acct-a");
    assert_eq!(decision.admission().unwrap().reason, AdmitReason::StickyHit);
    assert_eq!(
        decision.admission().unwrap().affinity,
        AffinityOutcome::Retained {
            pin_id: "pin-acct-a".into(),
            pin_generation: 3
        }
    );
    // Cold work still sees no headroom on the same account.
    st.affinity = None;
    let decision = decide(&request(), &st, NOW);
    assert_eq!(admitted(&decision), "acct-b");
    assert!(matches!(
        exclusions(&decision, "acct-a"),
        [ExclusionReason::BelowReserve { .. }]
    ));
}

#[test]
fn confirmed_short_hold_returns_account_hold_within_the_callers_wait() {
    let pool = |reset| {
        let mut st = state(vec![
            account("acct-a", Some(reading(10.0, 10.0))),
            account("acct-b", Some(reading(10.0, 10.0))),
        ]);
        st.affinity = Some(affinity("acct-a", "claude-sonnet-5", 3));
        st.fences.push(five_hour_fence("acct-a", reset));
        st
    };
    let st = pool(ResetTime::At(NOW + 14 * MINUTE));
    let decision = decide(&request(), &st, NOW);
    let hold = decision.hold().expect("hold");
    assert_eq!(hold.account_id, "acct-a");
    assert_eq!(hold.base_retry_after_s, 840);
    assert_eq!(hold.retry_after_s, 846);
    assert_eq!(hold.pin_generation, 3);

    // Retry-After above `hold_wait_max_s`, or a wait of 0: a sibling.
    for wait in [845, 0] {
        let mut req = request();
        req.hold_wait_max_s = wait;
        let decision = decide(&req, &st, NOW);
        assert_eq!(admitted(&decision), "acct-b");
        assert_eq!(
            invalidated(&decision),
            InvalidationReason::HoldExceedsWait { retry_after_s: 846 }
        );
    }

    let decision = decide(&request(), &pool(ResetTime::At(NOW + 15 * MINUTE + 1)), NOW);
    assert_eq!(admitted(&decision), "acct-b");
    assert_eq!(
        invalidated(&decision),
        InvalidationReason::HoldExceedsWait { retry_after_s: 907 }
    );

    // A wait cap cannot supply a missing or unparseable reset.
    for reset in [ResetTime::Missing, ResetTime::Unparsable] {
        let decision = decide(&request(), &pool(reset), NOW);
        assert_eq!(admitted(&decision), "acct-b");
        assert_eq!(
            invalidated(&decision),
            InvalidationReason::ConfirmedExhaustion {
                pool: Some(PoolKey::general(GeneralWindow::FiveHour))
            }
        );
    }
}

#[test]
fn blocked_affinity_uses_runner_wait_cap_and_provider_ceiling() {
    use striatum_core::accounts::{decide_with_context, AccountStrategy, AllocationContext};

    for full_reading in [false, true] {
        let mut quota = reading(10.0, 10.0);
        if full_reading {
            quota.five_hour.as_mut().unwrap().used_percent = 100.0;
            quota.five_hour.as_mut().unwrap().resets_at = ResetTime::At(NOW + 40 * MINUTE);
        }
        let mut st = state(vec![
            account("acct-a", Some(quota)),
            account("acct-b", Some(reading(10.0, 10.0))),
        ]);
        st.affinity = Some(affinity("acct-a", "claude-sonnet-5", 3));
        st.fences
            .push(five_hour_fence("acct-a", ResetTime::At(NOW + 40 * MINUTE)));
        assert_eq!(st.policy.max_hold_s, 3600);
        let mut req = request();
        for (cap, holds) in [(3000, true), (900, false), (0, false)] {
            req.hold_wait_max_s = cap;
            let decision = decide(&req, &st, NOW);
            if holds {
                let hold = decision.hold().expect("40-minute reset fits runner cap");
                assert_eq!(hold.reset_at_ms, NOW + 40 * MINUTE);
                assert_eq!(hold.retry_after_s, 2406);
            } else {
                assert_eq!(admitted(&decision), "acct-b");
                assert_eq!(
                    invalidated(&decision),
                    InvalidationReason::HoldExceedsWait {
                        retry_after_s: 2406
                    }
                );
            }
        }
        req.hold_wait_max_s = 10_000;
        st.policy.max_hold_s = 2405;
        assert_eq!(admitted(&decide(&req, &st, NOW)), "acct-b");
        st.policy.max_hold_s = 2406;
        assert_eq!(decide(&req, &st, NOW).hold().unwrap().retry_after_s, 2406);

        let context = AllocationContext {
            hold_ok: Some(false),
            ..Default::default()
        };
        assert_eq!(
            admitted(&decide_with_context(&req, &st, NOW, &context)),
            "acct-b"
        );
        st.policy.strategy = AccountStrategy::Ordered;
        assert_eq!(admitted(&decide(&req, &st, NOW)), "acct-b");
    }
}

#[test]
fn unknown_blocking_reset_outranks_known_resets_whatever_the_wait_cap() {
    for reset in [ResetTime::Missing, ResetTime::Unparsable] {
        for cap in [0, 900, 3000, u64::MAX] {
            let mut st = state(vec![
                account("acct-a", Some(reading(10.0, 10.0))),
                account("acct-b", Some(reading(10.0, 10.0))),
            ]);
            st.affinity = Some(affinity("acct-a", "claude-sonnet-5", 3));
            st.fences
                .push(five_hour_fence("acct-a", ResetTime::At(NOW + 10 * MINUTE)));
            st.fences.push(fence(
                "acct-a",
                FenceScope::General(GeneralWindow::SevenDay),
                reset,
            ));
            let mut req = request();
            req.hold_wait_max_s = cap;
            assert_eq!(admitted(&decide(&req, &st, NOW)), "acct-b");
        }
    }
}

/// A quota reading alone neither holds nor moves an established session,
/// regardless of its reset or the caller's willingness to wait.
#[test]
fn full_readings_retain_regardless_of_reset_and_wait_cap() {
    let pool = |five: striatum_core::accounts::QuotaReading| {
        let mut st = state(vec![
            account("acct-a", Some(five)),
            account("acct-b", Some(reading(10.0, 10.0))),
        ]);
        st.affinity = Some(affinity("acct-a", "claude-sonnet-5", 3));
        st
    };
    let full_100 = |reset| {
        let mut r = reading(100.0, 10.0);
        r.five_hour.as_mut().unwrap().resets_at = reset;
        r
    };
    for reset in [
        ResetTime::At(NOW + 14 * MINUTE),
        ResetTime::At(NOW + 15 * MINUTE + 1),
        ResetTime::At(NOW + 2 * HOUR),
        ResetTime::At(NOW),
        ResetTime::At(NOW - MINUTE),
        ResetTime::Unparsable,
        ResetTime::Missing,
    ] {
        for cap in [0, 845, 906, 907, 3600] {
            let mut req = request();
            req.hold_wait_max_s = cap;
            let decision = decide(&req, &pool(full_100(reset)), NOW);
            assert_eq!(admitted(&decision), "acct-a", "{reset:?}, cap={cap}");
            assert_eq!(decision.admission().unwrap().reason, AdmitReason::StickyHit);
        }
    }

    // A stale reading never justifies it: the conversation stays.
    let mut stale = full_100(ResetTime::At(NOW + 14 * MINUTE));
    stale.observed_at_ms = Some(NOW - 6 * MINUTE);
    let decision = decide(&request(), &pool(stale), NOW);
    assert_eq!(decision.admission().unwrap().reason, AdmitReason::StickyHit);

    // A newer reading below 100 also retains the session.
    let decision = decide(&request(), &pool(reading(60.0, 10.0)), NOW);
    assert_eq!(decision.admission().unwrap().reason, AdmitReason::StickyHit);
}

/// Full family-scope and seven-day readings do not create blockers or extend
/// the hold of an independently confirmed five-hour refusal.
#[test]
fn full_scope_or_seven_day_readings_do_not_override_confirmed_hold() {
    let mut fable_full = reading(100.0, 10.0);
    fable_full.five_hour.as_mut().unwrap().resets_at = ResetTime::At(NOW + 14 * MINUTE);
    fable_full.scoped = ScopedList::Listed(vec![fable_window(100.0)]);
    let mut seven_full = reading(100.0, 100.0);
    seven_full.five_hour.as_mut().unwrap().resets_at = ResetTime::At(NOW + 14 * MINUTE);
    for (model, quota) in [
        ("claude-fable-5", fable_full),
        ("claude-sonnet-5", seven_full),
    ] {
        let mut healthy = reading(10.0, 10.0);
        healthy.scoped = ScopedList::Listed(vec![fable_window(10.0)]);
        let mut st = state(vec![
            account("acct-a", Some(quota)),
            account("acct-b", Some(healthy)),
        ]);
        st.affinity = Some(affinity("acct-a", model, 3));
        // Readings alone cannot hold the session.
        let decision = decide(&with_model(request(), model), &st, NOW);
        assert_eq!(decision.admission().unwrap().reason, AdmitReason::StickyHit);
        assert_eq!(admitted(&decision), "acct-a");
        // Plus a confirmed 5h fence 14 minutes from reset.
        st.fences
            .push(five_hour_fence("acct-a", ResetTime::At(NOW + 14 * MINUTE)));
        let decision = decide(&with_model(request(), model), &st, NOW);
        let hold = decision.hold().expect("confirmed five-hour hold");
        assert_eq!(hold.basis, HoldBasis::ConfirmedFence);
        assert_eq!(hold.reset_at_ms, NOW + 14 * MINUTE);
        assert_eq!(hold.retry_after_s, 846);
    }
}

/// A full reading cannot strand a sticky session when no sibling is available.
#[test]
fn full_readings_without_a_sibling_retain_the_existing_pin() {
    let mut seven = reading(10.0, 100.0);
    seven.observed_at_ms = Some(NOW - MINUTE);
    let mut five_no_reset = reading(100.0, 10.0);
    five_no_reset.five_hour.as_mut().unwrap().resets_at = ResetTime::Missing;
    let mut fable = reading(10.0, 10.0);
    fable.scoped = ScopedList::Listed(vec![fable_window(100.0)]);
    for (model, quota) in [
        ("claude-sonnet-5", seven),
        ("claude-sonnet-5", five_no_reset),
        ("claude-fable-5", fable),
    ] {
        let mut st = state(vec![account("acct-a", Some(quota))]);
        st.affinity = Some(affinity("acct-a", model, 3));
        let decision = decide(&with_model(request(), model), &st, NOW);
        assert_eq!(admitted(&decision), "acct-a");
        assert_eq!(
            decision.admission().unwrap().affinity,
            AffinityOutcome::Retained {
                pin_id: "pin-acct-a".into(),
                pin_generation: 3,
            }
        );
    }
}

/// A full reading is not an independent blocker: the confirmed refusal alone
/// determines whether to hold or move, even when the reading's reset is later.
#[test]
fn confirmed_block_decides_the_hold_regardless_of_full_reading_reset() {
    let pool = |fence_reset, reading_reset| {
        let mut fresh = reading(100.0, 10.0);
        fresh.five_hour.as_mut().unwrap().resets_at = reading_reset;
        let mut st = state(vec![
            account("acct-a", Some(fresh)),
            account("acct-b", Some(reading(10.0, 10.0))),
        ]);
        st.affinity = Some(affinity("acct-a", "claude-sonnet-5", 3));
        st.fences.push(five_hour_fence("acct-a", fence_reset));
        st
    };
    // Block resets in 2 h, reading says 14 min: move.
    let st = pool(
        ResetTime::At(NOW + 2 * HOUR),
        ResetTime::At(NOW + 14 * MINUTE),
    );
    let decision = decide(&request(), &st, NOW);
    assert_eq!(admitted(&decision), "acct-b");
    assert_eq!(
        invalidated(&decision),
        InvalidationReason::ConfirmedExhaustion {
            pool: Some(PoolKey::general(GeneralWindow::FiveHour))
        }
    );
    // Block resets in 14 min, reading says 2 h: hold on the confirmed block.
    let st = pool(
        ResetTime::At(NOW + 14 * MINUTE),
        ResetTime::At(NOW + 2 * HOUR),
    );
    let decision = decide(&request(), &st, NOW);
    let hold = decision.hold().expect("confirmed hold");
    assert_eq!(hold.basis, HoldBasis::ConfirmedFence);
    assert_eq!(hold.reset_at_ms, NOW + 14 * MINUTE);
    assert_eq!(hold.retry_after_s, 846);
    // Both 14 min away: a hold, on the confirmed block.
    let st = pool(
        ResetTime::At(NOW + 14 * MINUTE),
        ResetTime::At(NOW + 14 * MINUTE),
    );
    let decision = decide(&request(), &st, NOW);
    let hold = decision.hold().expect("confirmed hold");
    assert_eq!(hold.basis, HoldBasis::ConfirmedFence);
    assert_eq!(hold.reset_at_ms, NOW + 14 * MINUTE);
    assert_eq!(hold.retry_after_s, 846);
}

/// The hold rule looks only at the window that blocks continuation: a 7-day
/// or model-scoped block resetting within the bound holds like a 5-hour one,
/// and any block beyond the bound moves, with no fixed window order.
#[test]
fn any_blocking_window_holds_within_the_bound_and_moves_beyond_it() {
    let pool = |model: &str| {
        let mut st = state(vec![
            account("acct-a", Some(reading(10.0, 10.0))),
            account("acct-b", Some(reading(10.0, 10.0))),
        ]);
        st.affinity = Some(affinity("acct-a", model, 3));
        st
    };
    let seven_day = |reset| {
        fence(
            "acct-a",
            FenceScope::General(GeneralWindow::SevenDay),
            reset,
        )
    };
    // A 7-day window resetting in 10 minutes holds.
    let mut st = pool("claude-sonnet-5");
    st.fences.push(seven_day(ResetTime::At(NOW + 10 * MINUTE)));
    let hold = decide(&request(), &st, NOW);
    let hold = hold.hold().expect("a 7-day block 10 min from reset holds");
    assert_eq!(hold.reset_at_ms, NOW + 10 * MINUTE);

    // With a 5h block 5 minutes away and a 7d block an hour away, the 7d
    // block is the one that blocks continuation: move.
    let mut st = pool("claude-sonnet-5");
    st.fences.push(seven_day(ResetTime::At(NOW + HOUR)));
    st.fences
        .push(five_hour_fence("acct-a", ResetTime::At(NOW + 5 * MINUTE)));
    let decision = decide(&request(), &st, NOW);
    assert_eq!(
        invalidated(&decision),
        InvalidationReason::ConfirmedExhaustion {
            pool: Some(PoolKey::general(GeneralWindow::SevenDay))
        }
    );

    // A Fable block moves a Fable conversation, never an Opus one.
    let fable_fence = fence(
        "acct-a",
        FenceScope::Family(ModelFamily::Fable),
        ResetTime::At(NOW + HOUR),
    );
    let mut st = pool("claude-fable-5-1");
    st.fences.push(fable_fence.clone());
    let decision = decide(&with_model(request(), "claude-fable-5-1"), &st, NOW);
    assert_eq!(
        invalidated(&decision),
        InvalidationReason::ConfirmedExhaustion {
            pool: fable_fence.pool.clone()
        }
    );
    let mut st = pool("claude-opus-5-5");
    st.fences.push(fable_fence);
    let decision = decide(&with_model(request(), "claude-opus-5-5"), &st, NOW);
    assert_eq!(decision.admission().unwrap().reason, AdmitReason::StickyHit);
}

/// A reset does not expire confirmed exhaustion. Only newer fresh headroom
/// recovers its blocked window, whether that reading arrives before or after
/// the reset; an older or simultaneous reading cannot prove recovery.
#[test]
fn a_block_survives_its_reset_and_only_newer_headroom_lifts_it() {
    let pool = |reset: ResetTime, observed_at_ms: i64, seven_used: f64| {
        let mut fresh = reading(0.0, seven_used);
        fresh.observed_at_ms = Some(observed_at_ms);
        let mut st = state(vec![account("acct-a", Some(fresh))]);
        let mut block = fence(
            "acct-a",
            FenceScope::General(GeneralWindow::SevenDay),
            reset,
        );
        block.observed_at_ms = NOW - 2 * MINUTE;
        st.fences.push(block);
        st
    };
    let fenced = |decision: &Decision| {
        exclusions(decision, "acct-a")
            .iter()
            .any(|reason| matches!(reason, ExclusionReason::ConfirmedFence { .. }))
    };
    let passed = ResetTime::At(NOW - HOUR);
    let ahead = ResetTime::At(NOW + HOUR);

    // A passed reset is not recovery evidence, including with old headroom.
    let decision = decide(&request(), &pool(passed, NOW - 3 * MINUTE, 0.0), NOW);
    assert!(fenced(&decision), "{decision:?}");
    let decision = decide(&request(), &pool(passed, NOW - MINUTE, 100.0), NOW);
    assert!(fenced(&decision), "{decision:?}");
    let decision = decide(&request(), &pool(passed, NOW - MINUTE, 0.0), NOW);
    assert!(!fenced(&decision), "{decision:?}");
    assert_eq!(admitted(&decision), "acct-a");

    // Newer headroom lifts it before the reset.
    let decision = decide(&request(), &pool(ahead, NOW - MINUTE, 0.0), NOW);
    assert!(!fenced(&decision), "{decision:?}");
    // Older headroom arriving late does not, nor does headroom observed at
    // the same instant as the exhaustion.
    for observed_at in [NOW - 3 * MINUTE, NOW - 2 * MINUTE] {
        let decision = decide(&request(), &pool(ahead, observed_at, 0.0), NOW);
        assert!(fenced(&decision), "{observed_at}: {decision:?}");
    }
    // A newer reading still at 100% on the blocked window keeps it.
    let decision = decide(&request(), &pool(ahead, NOW - MINUTE, 100.0), NOW);
    assert!(fenced(&decision), "{decision:?}");
}

#[test]
fn a_migrated_unknown_scope_block_moves_only_its_family() {
    let mut st = state(vec![account("acct-a", Some(reading(10.0, 10.0)))]);
    st.affinity = Some(affinity("acct-a", "claude-sonnet-5", 3));
    let block = fence(
        "acct-a",
        FenceScope::UnknownScope(ModelFamily::Opus),
        ResetTime::Missing,
    );
    st.fences.push(block.clone());
    let decision = decide(&request(), &st, NOW);
    assert_eq!(decision.admission().unwrap().reason, AdmitReason::StickyHit);

    st.affinity = Some(affinity("acct-a", "claude-opus-5-5", 3));
    let decision = decide(&with_model(request(), "claude-opus-5-5"), &st, NOW);
    assert_eq!(
        invalidated(&decision),
        InvalidationReason::ConfirmedExhaustion { pool: block.pool }
    );
    // Cold Opus work is blocked on that account too.
    assert_eq!(refused(&decision), RefusalCode::AccountPoolExhausted);
}

#[test]
fn principal_refusal_exclusion_invalidates_affinity_until_a_digest_moves_or_an_hour_passes() {
    let exclusion = PrincipalExclusion {
        principal: request().principal,
        credential_id: credential_id("acct-a"),
        runner_view_digest: "runner-view-1".into(),
        roster_view_digest: "roster-1".into(),
        recorded_at_ms: NOW - HOUR + 1,
    };
    let mut st = state(vec![account("acct-a", Some(reading(10.0, 10.0)))]);
    st.affinity = Some(affinity("acct-a", "claude-sonnet-5", 3));
    st.principal_exclusions.push(exclusion.clone());
    let mut req = request();
    req.candidates = Some(candidates(&["acct-a"]));
    let decision = decide(&req, &st, NOW);
    assert_eq!(
        invalidated(&decision),
        InvalidationReason::PrincipalExcluded
    );
    assert_eq!(refused(&decision), RefusalCode::AccountNotAuthorized);

    // Another principal is unaffected.
    let mut other = req.clone();
    other.principal = "reserved:broca".into();
    assert_eq!(
        decide(&other, &st, NOW).admission().unwrap().reason,
        AdmitReason::StickyHit
    );

    // The runner reports a different view digest: the exclusion ends.
    let mut moved = req.clone();
    moved.candidates.as_mut().unwrap().view_digest = "runner-view-2".into();
    assert_eq!(
        decide(&moved, &st, NOW).admission().unwrap().reason,
        AdmitReason::StickyHit
    );

    // Routing's roster digest moves, or one hour passes: it ends too.
    let mut rolled = st.clone();
    rolled.roster.as_mut().unwrap().view_digest = "roster-2".into();
    assert_eq!(
        decide(&req, &rolled, NOW).admission().unwrap().reason,
        AdmitReason::StickyHit
    );
    let mut aged = st.clone();
    aged.principal_exclusions[0].recorded_at_ms = NOW - HOUR;
    assert_eq!(
        decide(&req, &aged, NOW).admission().unwrap().reason,
        AdmitReason::StickyHit
    );
}

#[test]
fn identity_withdrawal_and_credential_rebind_invalidate_affinity() {
    let mut st = state(vec![account("acct-b", Some(reading(10.0, 10.0)))]);
    st.affinity = Some(affinity("acct-a", "claude-sonnet-5", 3));
    assert_eq!(
        invalidated(&decide(&request(), &st, NOW)),
        InvalidationReason::IdentityWithdrawn
    );

    // `--replace` rebound acct-a's credential id to acct-b.
    let mut st = state(vec![
        account("acct-a", Some(reading(10.0, 10.0))),
        account("acct-b", Some(reading(10.0, 10.0))),
    ]);
    st.roster.as_mut().unwrap().accounts[0].credentials[0].credential_id =
        "oauth:anthropic:new".into();
    st.roster.as_mut().unwrap().accounts[1]
        .credentials
        .push(CredentialRecord {
            credential_id: credential_id("acct-a"),
            default_record: false,
            shared_copy: false,
            needs_reauth: false,
        });
    st.affinity = Some(affinity("acct-a", "claude-sonnet-5", 3));
    assert_eq!(
        invalidated(&decide(&request(), &st, NOW)),
        InvalidationReason::CredentialRebound
    );
}

#[test]
fn roster_outage_blocks_cold_work_but_not_affinity() {
    let mut st = state(vec![account("acct-a", Some(reading(10.0, 10.0)))]);
    st.roster.as_mut().unwrap().fetched_at_ms = NOW - 24 * HOUR;
    let decision = decide(&request(), &st, NOW);
    assert_eq!(refused(&decision), RefusalCode::AccountSelectionUnavailable);
    assert!(decision.explanation.roster.as_ref().unwrap().expired);

    st.affinity = Some(affinity("acct-a", "claude-sonnet-5", 3));
    assert_eq!(
        decide(&request(), &st, NOW).admission().unwrap().reason,
        AdmitReason::StickyHit
    );

    // Boot with no persisted roster.
    st.roster = None;
    assert_eq!(
        decide(&request(), &st, NOW).admission().unwrap().reason,
        AdmitReason::StickyHit
    );
    st.affinity = None;
    assert_eq!(
        refused(&decide(&request(), &st, NOW)),
        RefusalCode::AccountSelectionUnavailable
    );
}

// ---- step 3: cold exclusions ---------------------------------------------

#[test]
fn cold_work_excludes_each_unusable_account_with_its_reason() {
    let with = |f: &dyn Fn(&mut striatum_core::accounts::QuotaReading)| {
        let mut r = reading(10.0, 10.0);
        f(&mut r);
        Some(r)
    };
    let mut reauth = account("acct-reauth", Some(reading(10.0, 10.0)));
    reauth.credentials[0].needs_reauth = true;
    let accounts = vec![
        reauth,
        account(
            "acct-error",
            with(&|r| r.error_class = Some("credential_unusable".into())),
        ),
        account(
            "acct-future",
            with(&|r| r.observed_at_ms = Some(NOW + 2 * MINUTE)),
        ),
        account(
            "acct-old",
            with(&|r| r.observed_at_ms = Some(NOW - 20 * MINUTE)),
        ),
        account("acct-no-7d", with(&|r| r.seven_day = None)),
        account(
            "acct-bad-pct",
            with(&|r| r.seven_day.as_mut().unwrap().used_percent = 101.0),
        ),
        account("acct-no-time", with(&|r| r.observed_at_ms = None)),
        account(
            "acct-stale-odd",
            with(&|r| {
                r.stale = Some(StaleDisclosure {
                    since_ms: Some(NOW - MINUTE),
                    class: Some("auth_failed".into()),
                })
            }),
        ),
        account("acct-unlisted", Some(reading(0.0, 0.0))),
        account("acct-missing", None),
        account(
            "acct-ok",
            with(&|r| {
                r.stale = Some(StaleDisclosure {
                    since_ms: Some(NOW - MINUTE),
                    class: Some("upstream_failed".into()),
                });
                r.observed_at_ms = Some(NOW - 4 * MINUTE);
            }),
        ),
    ];
    let listed: Vec<&str> = [
        "acct-reauth",
        "acct-error",
        "acct-future",
        "acct-old",
        "acct-no-7d",
        "acct-bad-pct",
        "acct-no-time",
        "acct-stale-odd",
        "acct-missing",
        "acct-ok",
    ]
    .to_vec();
    let mut req = request();
    req.candidates = Some(candidates(&listed));
    let decision = decide(&req, &state(accounts), NOW);
    assert_eq!(admitted(&decision), "acct-ok");
    let only = |account: &str| exclusions(&decision, account).to_vec();
    assert_eq!(only("acct-reauth"), vec![ExclusionReason::ReauthRequired]);
    assert_eq!(
        only("acct-error"),
        vec![ExclusionReason::EntryErrorClass {
            error_class: "credential_unusable".into()
        }]
    );
    assert_eq!(
        only("acct-future"),
        vec![ExclusionReason::ClockInvalid {
            observed_at_ms: NOW + 2 * MINUTE
        }]
    );
    assert_eq!(
        only("acct-old"),
        vec![ExclusionReason::AgeExcluded {
            age_ms: 20 * MINUTE
        }]
    );
    assert_eq!(
        only("acct-no-7d"),
        vec![ExclusionReason::GeneralWindowMissing {
            window: GeneralWindow::SevenDay
        }]
    );
    assert_eq!(
        only("acct-bad-pct"),
        vec![ExclusionReason::InvalidPercent {
            window: ApplicableWindow::SevenDay
        }]
    );
    assert_eq!(
        only("acct-no-time"),
        vec![ExclusionReason::TimestampMissing]
    );
    assert_eq!(
        only("acct-stale-odd"),
        vec![ExclusionReason::StaleClassUnknown {
            class: "auth_failed".into()
        }]
    );
    assert_eq!(
        only("acct-unlisted"),
        vec![ExclusionReason::NotInRunnerCandidates]
    );
    assert_eq!(only("acct-missing"), vec![ExclusionReason::QuotaMissing]);
}

#[test]
fn family_scope_excludes_only_its_family_and_absent_scope_passes() {
    let fable_exhausted = || {
        let mut r = reading(10.0, 10.0);
        r.scoped = ScopedList::Listed(vec![fable_window(100.0)]);
        r
    };
    let mut healthy = reading(10.0, 10.0);
    healthy.scoped = ScopedList::Listed(vec![fable_window(90.0)]);
    let st = state(vec![
        account("acct-a", Some(fable_exhausted())),
        account("acct-b", Some(healthy)),
    ]);
    let decision = decide(&with_model(request(), "claude-fable-5-1[1m]"), &st, NOW);
    assert_eq!(admitted(&decision), "acct-b");
    assert_eq!(
        exclusions(&decision, "acct-a"),
        [ExclusionReason::ScopeExhausted {
            family: ModelFamily::Fable
        }]
    );
    // A present, valid scoped window joins the weight.
    let note = decision.account_note("acct-b").unwrap();
    assert!(note
        .window_weights
        .iter()
        .any(|w| w.window == ApplicableWindow::FamilyScope && w.spendable == 10.0));

    // Fable exhaustion never excludes Mythos or Opus.
    let only_a = state(vec![account("acct-a", Some(fable_exhausted()))]);
    for model in ["claude-mythos-5-1", "claude-opus-5-5"] {
        assert_eq!(
            admitted(&decide(&with_model(request(), model), &only_a, NOW)),
            "acct-a"
        );
    }

    // Missing and explicitly empty scoped lists pass, and stay distinct.
    for (scoped, expected) in [
        (ScopedList::Missing, ScopedListState::Missing),
        (
            ScopedList::Listed(Vec::new()),
            ScopedListState::ExplicitEmpty,
        ),
    ] {
        let mut r = reading(10.0, 10.0);
        r.scoped = scoped;
        let decision = decide(
            &with_model(request(), "claude-fable-5"),
            &state(vec![account("acct-a", Some(r))]),
            NOW,
        );
        assert_eq!(admitted(&decision), "acct-a");
        assert_eq!(
            decision.account_note("acct-a").unwrap().scoped_list,
            Some(expected)
        );
    }
}

#[test]
fn model_id_scopes_gate_cold_but_retain_sticky_and_all_matching_windows_apply() {
    let model = "claude-nova-8[1m]";
    let mut r = reading(10.0, 10.0);
    r.scoped = ScopedList::Listed(vec![
        ScopedWindow {
            measured_percent: None,
            scope_id: "Nova".into(),
            used_percent: 5.0,
            ..fable_window(5.0)
        },
        ScopedWindow {
            measured_percent: None,
            scope_id: "claude-nova-8".into(),
            used_percent: 100.0,
            resets_at: ResetTime::At(NOW + 5 * MINUTE),
            ..fable_window(100.0)
        },
    ]);
    let mut st = state(vec![account("acct-a", Some(r.clone()))]);
    let req = with_model(request(), model);
    let cold = decide(&req, &st, NOW);
    assert!(cold.hold().is_some(), "{cold:?}");
    assert!(exclusions(&cold, "acct-a")
        .iter()
        .any(|reason| matches!(reason, ExclusionReason::ScopeExhausted { .. })));
    st.affinity = Some(affinity("acct-a", model, 1));
    let sticky = decide(&req, &st, NOW);
    assert_eq!(admitted(&sticky), "acct-a");
    assert_eq!(sticky.admission().unwrap().reason, AdmitReason::StickyHit);

    if let ScopedList::Listed(windows) = &mut r.scoped {
        windows[1].used_percent = 50.0;
    }
    let healthy = decide(&req, &state(vec![account("acct-a", Some(r))]), NOW);
    assert_eq!(admitted(&healthy), "acct-a");
    assert_eq!(
        healthy
            .account_note("acct-a")
            .unwrap()
            .window_weights
            .iter()
            .filter(|window| window.window == ApplicableWindow::FamilyScope)
            .count(),
        2
    );
}

#[test]
fn unrelated_scope_id_does_not_make_model_quota_unknown() {
    let mut r = reading(10.0, 10.0);
    r.scoped = ScopedList::Listed(vec![ScopedWindow {
        measured_percent: None,
        scope_id: "claude-fable-weekly-v2".into(),
        window_minutes: 10_080,
        used_percent: 5.0,
        resets_at: ResetTime::Missing,
    }]);
    let st = state(vec![account("acct-a", Some(r))]);
    let decision = decide(&with_model(request(), "claude-fable-5"), &st, NOW);
    assert_eq!(admitted(&decision), "acct-a");
    assert!(exclusions(&decision, "acct-a").is_empty());
    assert!(decision
        .account_note("acct-a")
        .unwrap()
        .window_weights
        .iter()
        .all(|window| window.window != ApplicableWindow::FamilyScope));
    assert_eq!(
        admitted(&decide(&with_model(request(), "claude-opus-5-5"), &st, NOW)),
        "acct-a"
    );
}

// ---- steps 4 and 5: reserve and weight -----------------------------------

#[test]
fn reserve_excludes_zero_weight_and_broca_needs_five_points() {
    let st = state(vec![
        account("acct-a", Some(reading(10.0, 99.5))),
        account("acct-b", Some(reading(10.0, 60.0))),
    ]);
    let decision = decide(&request(), &st, NOW);
    assert_eq!(admitted(&decision), "acct-b");
    assert_eq!(
        exclusions(&decision, "acct-a"),
        [ExclusionReason::BelowReserve {
            windows: vec![ApplicableWindow::SevenDay]
        }]
    );

    // Below the Broca floor with nothing above it: a Broca run is admitted
    // there anyway, marked as a below-floor admission, and the note keeps the
    // shortfall. The floor used to refuse this run outright.
    let st = state(vec![account("acct-a", Some(reading(10.0, 95.0)))]);
    assert_eq!(admitted(&decide(&request(), &st, NOW)), "acct-a");
    let mut broca = request();
    broca.caller = CallerKind::Broca;
    let decision = decide(&broca, &st, NOW);
    assert_eq!(admitted(&decision), "acct-a");
    assert_eq!(
        decision.admission().unwrap().reason,
        AdmitReason::ColdBelowBrocaFloor
    );
    assert_eq!(
        exclusions(&decision, "acct-a"),
        [ExclusionReason::BelowBrocaFloor {
            window: GeneralWindow::SevenDay,
            spendable: 4.0
        }]
    );
}

fn broca_request() -> AccountRequest {
    let mut broca = request();
    broca.caller = CallerKind::Broca;
    broca
}

#[test]
fn broca_floor_admits_the_most_headroom_when_no_account_clears_it() {
    // Three accounts at 100%, 95% and 96% weekly use: none has the floor's 5
    // spendable points, but two still have real quota. The 96% account resets
    // sooner, so its rate-based score is better; the 95% account has more
    // points left, and headroom decides below the floor.
    let mut sooner = reading(10.0, 96.0);
    sooner.seven_day.as_mut().unwrap().resets_at = ResetTime::At(NOW + HOUR);
    let st = state(vec![
        account("acct-a", Some(reading(10.0, 100.0))),
        account("acct-b", Some(reading(10.0, 95.0))),
        account("acct-c", Some(sooner)),
    ]);
    let decision = decide(&broca_request(), &st, NOW);
    assert_eq!(admitted(&decision), "acct-b");
    assert_eq!(
        decision.admission().unwrap().reason,
        AdmitReason::ColdBelowBrocaFloor
    );
    // The exhausted account stays out: the reserve still excludes it.
    assert!(
        exclusions(&decision, "acct-a").contains(&ExclusionReason::BelowReserve {
            windows: vec![ApplicableWindow::SevenDay]
        })
    );
    assert!(decision.account_note("acct-a").unwrap().score.is_none());
    // The 96% account was scored and would win on score alone.
    let score = |id| decision.account_note(id).unwrap().score.unwrap();
    assert!(score("acct-c") < score("acct-b"));
}

#[test]
fn broca_floor_still_prefers_an_account_that_clears_it() {
    // The 96% account resets in an hour, so it scores far better than the
    // 90% account; the floor still sends a Broca run to the 90% account.
    let mut sooner = reading(10.0, 96.0);
    sooner.seven_day.as_mut().unwrap().resets_at = ResetTime::At(NOW + HOUR);
    let st = state(vec![
        account("acct-a", Some(reading(10.0, 90.0))),
        account("acct-b", Some(sooner)),
    ]);
    assert_eq!(admitted(&decide(&request(), &st, NOW)), "acct-b");
    let decision = decide(&broca_request(), &st, NOW);
    assert_eq!(admitted(&decision), "acct-a");
    assert_eq!(
        decision.admission().unwrap().reason,
        AdmitReason::ColdScored
    );
    assert_eq!(
        exclusions(&decision, "acct-b"),
        [ExclusionReason::BelowBrocaFloor {
            window: GeneralWindow::SevenDay,
            spendable: 3.0
        }]
    );
    assert!(decision.account_note("acct-b").unwrap().score.is_none());
}

#[test]
fn broca_floor_fallback_never_crosses_the_reserve() {
    // At 99% used the 1-point reserve leaves nothing spendable: the Broca
    // floor's fallback does not reach past it.
    for used in [99.0, 99.5] {
        let st = state(vec![
            account("acct-a", Some(reading(10.0, used))),
            account("acct-b", Some(reading(used, 10.0))),
        ]);
        let decision = decide(&broca_request(), &st, NOW);
        assert_eq!(refused(&decision), RefusalCode::AccountPoolReserveLimited);
        assert!(
            exclusions(&decision, "acct-a").contains(&ExclusionReason::BelowReserve {
                windows: vec![ApplicableWindow::SevenDay]
            })
        );
        assert!(
            exclusions(&decision, "acct-b").contains(&ExclusionReason::BelowReserve {
                windows: vec![ApplicableWindow::FiveHour]
            })
        );
    }
}

#[test]
fn weight_is_the_minimum_window_rate_with_clamp_and_window_horizons() {
    let mut r = reading(40.0, 40.0);
    r.five_hour.as_mut().unwrap().resets_at = ResetTime::At(NOW + 30_000);
    r.seven_day.as_mut().unwrap().resets_at = ResetTime::Missing;
    let decision = decide(&request(), &state(vec![account("acct-a", Some(r))]), NOW);
    let note = decision.account_note("acct-a").unwrap();
    let five = &note.window_weights[0];
    assert_eq!(five.horizon_hours, 1.0 / 60.0);
    assert!((five.weight - 59.0 * 60.0).abs() < 1e-9);
    let seven = &note.window_weights[1];
    assert_eq!(seven.horizon_hours, 168.0);
    assert!((note.weight.unwrap() - 59.0 / 168.0).abs() < 1e-12);

    // After its reset a window is empty again, whatever was used before.
    let mut r = reading(40.0, 10.0);
    r.five_hour.as_mut().unwrap().resets_at = ResetTime::At(NOW - MINUTE);
    let decision = decide(&request(), &state(vec![account("acct-a", Some(r))]), NOW);
    let five = &decision.account_note("acct-a").unwrap().window_weights[0];
    assert!(five.reset_passed);
    assert_eq!(five.horizon_hours, 5.0);
    assert!((five.weight - 99.0 / 5.0).abs() < 1e-12);
}

#[test]
fn exhausted_zero_length_window_without_future_reset_is_below_reserve() {
    // When no reset is scheduled, the window's length is its weighting
    // duration. A zero-length window used to give 0 spendable / 0 hours = NaN;
    // the minimum across windows ignored that NaN, so the healthy 5h window
    // alone made an account with a spent window eligible.
    let mut r = reading(10.0, 10.0);
    r.general_windows = Some(vec![
        window(10.0, ResetTime::At(NOW + 2 * HOUR), 300),
        window(100.0, ResetTime::Missing, 0),
    ]);
    let decision = decide(&request(), &state(vec![account("acct-a", Some(r))]), NOW);
    assert_eq!(refused(&decision), RefusalCode::AccountPoolReserveLimited);
    assert_eq!(
        exclusions(&decision, "acct-a"),
        [ExclusionReason::BelowReserve {
            windows: vec![ApplicableWindow::Reported(0)]
        }]
    );
    let spent = &decision.account_note("acct-a").unwrap().window_weights[1];
    assert_eq!(spent.horizon_hours, 1.0 / 60.0);
    assert_eq!(spent.weight, 0.0);
}

#[test]
fn age_bands_full_discounted_and_excluded() {
    let at = |age: i64| {
        let mut r = reading(10.0, 10.0);
        r.observed_at_ms = Some(NOW - age);
        decide(&request(), &state(vec![account("acct-a", Some(r))]), NOW)
    };
    let note = |d: &Decision| {
        (
            d.account_note("acct-a").unwrap().age_band,
            d.account_note("acct-a").unwrap().age_factor,
        )
    };
    assert_eq!(note(&at(5 * MINUTE - 1)), (Some(AgeBand::Full), Some(1.0)));
    assert_eq!(
        note(&at(5 * MINUTE)),
        (Some(AgeBand::Discounted), Some(1.0))
    );
    assert_eq!(
        note(&at(12 * MINUTE + 30_000)),
        (Some(AgeBand::Discounted), Some(0.625))
    );
    // Past the last band the reading is no measure, but no limit either: the
    // account serves when no measured one can.
    let excluded = at(20 * MINUTE);
    assert_eq!(note(&excluded).0, Some(AgeBand::Excluded));
    assert_eq!(
        excluded.admission().unwrap().reason,
        AdmitReason::ColdUnmeasured
    );
    // The factor scales the weight.
    let full = at(0).account_note("acct-a").unwrap().weight.unwrap();
    let discounted = at(12 * MINUTE + 30_000)
        .account_note("acct-a")
        .unwrap()
        .weight
        .unwrap();
    assert!((discounted - full * 0.625).abs() < 1e-12);
}

// ---- step 6: score and demand --------------------------------------------

#[test]
fn pending_demand_counts_from_the_observation_point_minus_reflection_lag() {
    let mut st = state(vec![
        account("acct-a", Some(reading(10.0, 10.0))),
        account("acct-b", Some(reading(10.0, 10.0))),
    ]);
    // Equal accounts: the tie goes to account id order.
    assert_eq!(admitted(&decide(&request(), &st, NOW)), "acct-a");
    // A reservation newer than the reading minus 60 s pushes the next to b.
    st.admissions.push(demand(
        "acct-a",
        AdmissionState::Reserved,
        NOW - 30_000,
        1000,
    ));
    let decision = decide(&request(), &st, NOW);
    assert_eq!(admitted(&decision), "acct-b");
    assert_eq!(
        decision.account_note("acct-a").unwrap().pending_bytes,
        Some(1000)
    );
    // Older than the reflection lag: assumed reflected in the reading.
    st.admissions[0].committed_at_ms = NOW - 61_000;
    assert_eq!(
        decide(&request(), &st, NOW)
            .account_note("acct-a")
            .unwrap()
            .pending_bytes,
        Some(0)
    );
    // Released never counts; expired, started and finished do.
    st.admissions[0].committed_at_ms = NOW - 30_000;
    for (state_, counts) in [
        (AdmissionState::Released, false),
        (AdmissionState::Expired, true),
        (AdmissionState::Started, true),
        (AdmissionState::Finished, true),
    ] {
        st.admissions[0].state = state_;
        let pending = decide(&request(), &st, NOW)
            .account_note("acct-a")
            .unwrap()
            .pending_bytes;
        assert_eq!(pending, Some(if counts { 1000 } else { 0 }), "{state_:?}");
    }
}

#[test]
fn request_bytes_use_the_32_kib_estimate_or_at_least_one_byte() {
    let st = state(vec![account("acct-a", Some(reading(10.0, 10.0)))]);
    let mut req = request();
    req.initial_input_estimated = true;
    let admission = decide(&req, &st, NOW).admission().unwrap().clone();
    assert_eq!(
        (admission.request_bytes, admission.request_bytes_estimated),
        (32 * 1024, true)
    );
    let mut req = request();
    req.initial_input_bytes = 0;
    assert_eq!(decide(&req, &st, NOW).admission().unwrap().request_bytes, 1);
}

#[test]
fn ties_go_to_configured_order_then_account_id() {
    let mut st = state(vec![
        account("acct-a", Some(reading(10.0, 10.0))),
        account("acct-b", Some(reading(10.0, 10.0))),
    ]);
    st.policy.account_order = vec!["acct-b".into()];
    assert_eq!(admitted(&decide(&request(), &st, NOW)), "acct-b");
}

#[test]
fn no_candidate_reply_follows_step_six_precedence() {
    let reauth = |id: &str, quota| {
        let mut view = account(id, quota);
        view.credentials[0].needs_reauth = true;
        view
    };
    let fenced_state = |accounts| {
        let mut st = state(accounts);
        st.fences.push(fence(
            "acct-c",
            FenceScope::General(GeneralWindow::SevenDay),
            ResetTime::Missing,
        ));
        st
    };
    // An absent reading permits ordinary work; reserve-limited, exhausted and
    // re-auth siblings do not turn absence into a quota refusal.
    let decision = decide(
        &request(),
        &fenced_state(vec![
            account("acct-a", None),
            account("acct-b", Some(reading(10.0, 99.5))),
            account("acct-c", Some(reading(10.0, 10.0))),
            reauth("acct-d", Some(reading(10.0, 10.0))),
        ]),
        NOW,
    );
    assert_eq!(admitted(&decision), "acct-a");
    let absent = decision
        .explanation
        .accounts
        .iter()
        .find(|note| note.account_id == "acct-a")
        .unwrap();
    assert_eq!(absent.exclusions, vec![ExclusionReason::QuotaMissing]);
    assert!(absent.window_weights.is_empty());
    assert!(absent.age_band.is_none());

    // Reserve-limited, exhausted and re-auth: reserve limited, retrying when
    // the weekly window that blocks resets (in three days) plus 60 s. The
    // five-hour window resets in two hours, but it has room.
    let decision = decide(
        &request(),
        &fenced_state(vec![
            account("acct-b", Some(reading(10.0, 99.5))),
            account("acct-c", Some(reading(10.0, 10.0))),
            reauth("acct-d", Some(reading(10.0, 10.0))),
        ]),
        NOW,
    );
    assert_eq!(refused(&decision), RefusalCode::AccountPoolReserveLimited);
    assert_eq!(
        decision.refusal().unwrap().retry_after_s,
        Some(3 * 86_400 + 60)
    );

    // Exhausted and re-auth with no known reset: exhausted after 300 s.
    let decision = decide(
        &request(),
        &fenced_state(vec![account("acct-c", None), reauth("acct-d", None)]),
        NOW,
    );
    assert_eq!(refused(&decision), RefusalCode::AccountPoolExhausted);
    assert_eq!(decision.refusal().unwrap().retry_after_s, Some(300));

    // Every remaining account needs re-auth.
    let decision = decide(&request(), &state(vec![reauth("acct-d", None)]), NOW);
    assert_eq!(refused(&decision), RefusalCode::AccountReauthRequired);

    // Every candidate is refused for this principal.
    let mut st = state(vec![account("acct-a", Some(reading(10.0, 10.0)))]);
    st.principal_exclusions.push(PrincipalExclusion {
        principal: request().principal,
        credential_id: credential_id("acct-a"),
        runner_view_digest: "runner-view-1".into(),
        roster_view_digest: "roster-1".into(),
        recorded_at_ms: NOW,
    });
    assert_eq!(
        refused(&decide(&request(), &st, NOW)),
        RefusalCode::AccountNotAuthorized
    );

    // Every route blocked on the Fable scope: the retry uses the scoped
    // reset (96 h) and ignores the much earlier general 5h reset (2 h).
    let mut blocked = reading(10.0, 10.0);
    blocked.scoped = ScopedList::Listed(vec![fable_window(100.0)]);
    let st = state(vec![
        account("acct-a", Some(blocked.clone())),
        account("acct-b", Some(blocked)),
    ]);
    let decision = decide(&with_model(request(), "claude-fable-5"), &st, NOW);
    assert_eq!(refused(&decision), RefusalCode::AccountPoolReserveLimited);
    assert_eq!(
        decision.refusal().unwrap().retry_after_s,
        Some(96 * 3600 + 60)
    );

    // Every account at or above 99% gives reserve-limited, never a pick.
    let st = state(vec![
        account("acct-a", Some(reading(99.0, 10.0))),
        account("acct-b", Some(reading(10.0, 99.0))),
    ]);
    assert_eq!(
        refused(&decide(&request(), &st, NOW)),
        RefusalCode::AccountPoolReserveLimited
    );
}

/// Operator ruling: model reach emptying the pool is
/// `account_selection_unsupported` (not retryable); runner-candidate narrowing
/// emptying it is `account_selection_unavailable` (retryable) and names both
/// sides; `account_pool_exhausted` needs every account that survived reach and
/// candidacy to be confirmed exhausted.
#[test]
fn reach_and_candidacy_empty_pools_use_the_ruled_codes() {
    let opus_only = |id| {
        let mut view = account(id, Some(reading(10.0, 10.0)));
        view.model_reach = ModelReach::Only(vec!["claude-opus-5-5".into()]);
        view
    };
    let decision = decide(
        &request(),
        &state(vec![opus_only("acct-a"), opus_only("acct-b")]),
        NOW,
    );
    assert_eq!(refused(&decision), RefusalCode::AccountSelectionUnsupported);
    assert!(!decision.refusal().unwrap().retryable);

    let mut req = request();
    req.candidates = Some(candidates(&["acct-z"]));
    let st = state(vec![account("acct-a", Some(reading(10.0, 10.0)))]);
    let decision = decide(&req, &st, NOW);
    assert_eq!(refused(&decision), RefusalCode::AccountSelectionUnavailable);
    assert!(decision.refusal().unwrap().retryable);
    assert_eq!(
        decision.explanation.roster.as_ref().unwrap().account_ids,
        vec!["acct-a"]
    );
    assert_eq!(
        decision.explanation.runner_candidates.as_ref().unwrap()[0].account_id,
        "acct-z"
    );

    let mut req = request();
    req.candidates = Some(candidates(&["acct-a", "acct-c"]));
    let mut st = state(vec![
        opus_only("acct-a"),
        account("acct-b", Some(reading(10.0, 10.0))),
        account("acct-c", Some(reading(10.0, 10.0))),
    ]);
    st.fences.push(fence(
        "acct-c",
        FenceScope::General(GeneralWindow::SevenDay),
        ResetTime::Missing,
    ));
    assert_eq!(
        refused(&decide(&req, &st, NOW)),
        RefusalCode::AccountPoolExhausted
    );
}

// ---- step 7: direct Opus and Fable preservation --------------------------

fn fable_spent(five: f64, seven: f64) -> striatum_core::accounts::QuotaReading {
    let mut r = reading(five, seven);
    r.scoped = ScopedList::Listed(vec![fable_window(100.0)]);
    r
}

#[test]
fn direct_opus_prefers_fresh_fable_exhausted_accounts_within_factor_two() {
    let mut st = state(vec![
        account("acct-a", Some(fable_spent(10.0, 10.0))),
        account("acct-b", Some(reading(10.0, 10.0))),
        account("acct-c", Some(reading(10.0, 10.0))),
        account("acct-d", Some(reading(10.0, 10.0))),
        account("acct-e", Some(reading(10.0, 10.0))),
    ]);
    let req = with_model(request(), "claude-opus-5-5");
    let mut counts = std::collections::BTreeMap::<String, usize>::new();
    for _ in 0..20 {
        let decision = decide(&req, &st, NOW);
        let id = admitted(&decision).to_string();
        st.admissions
            .push(demand(&id, AdmissionState::Reserved, NOW, 1000));
        *counts.entry(id).or_default() += 1;
    }
    // More than its one-fifth weighted share, but work spills to every sibling.
    assert!(counts["acct-a"] > 4, "{counts:?}");
    assert_eq!(counts.len(), 5, "{counts:?}");
    let first = decide(
        &req,
        &state(vec![account("acct-a", Some(fable_spent(10.0, 10.0)))]),
        NOW,
    );
    assert!(first.account_note("acct-a").unwrap().fable_preserved);
}

#[test]
fn fable_preservation_never_fails_healthy_siblings_or_applies_to_recovery() {
    // Zero general weight on the Fable-exhausted account: a sibling, not a failure.
    let st = state(vec![
        account("acct-a", Some(fable_spent(10.0, 100.0))),
        account("acct-b", Some(reading(10.0, 10.0))),
    ]);
    assert_eq!(
        admitted(&decide(&with_model(request(), "claude-opus-5-5"), &st, NOW)),
        "acct-b"
    );

    // Equal accounts: preservation picks the Fable-exhausted one for direct
    // Opus only, not for work reached through safety recovery or in the
    // discounted band.
    let st = state(vec![
        account("acct-b", Some(reading(10.0, 10.0))),
        account("acct-z", Some(fable_spent(10.0, 10.0))),
    ]);
    assert_eq!(
        admitted(&decide(&with_model(request(), "claude-opus-5-5"), &st, NOW)),
        "acct-z"
    );
    let mut recovery = with_model(request(), "claude-fable-5");
    recovery.model = "claude-opus-5-5".into();
    recovery.via_safety_recovery = true;
    assert_eq!(admitted(&decide(&recovery, &st, NOW)), "acct-b");
    let mut discounted = st.clone();
    for view in &mut discounted.roster.as_mut().unwrap().accounts {
        view.quota.as_mut().unwrap().observed_at_ms = Some(NOW - 6 * MINUTE);
    }
    assert_eq!(
        admitted(&decide(
            &with_model(request(), "claude-opus-5-5"),
            &discounted,
            NOW
        )),
        "acct-b"
    );
}

#[test]
fn a_score_that_is_not_a_number_never_outranks_a_numeric_score() {
    // A non-finite preservation factor turns the preserved account's score
    // into NaN. It must rank after every numeric score, in either roster
    // order: a partial comparison called it equal to everything, so the
    // account-id tie-break picked `acct-a`.
    let mut st = state(vec![
        account("acct-a", Some(fable_spent(10.0, 10.0))),
        account("acct-b", Some(reading(50.0, 50.0))),
    ]);
    st.policy.fable_preservation_factor = f64::NAN;
    let req = with_model(request(), "claude-opus-5-5");
    let decision = decide(&req, &st, NOW);
    assert!(decision
        .account_note("acct-a")
        .unwrap()
        .score
        .unwrap()
        .is_nan());
    assert_eq!(admitted(&decision), "acct-b");
    st.roster.as_mut().unwrap().accounts.reverse();
    assert_eq!(admitted(&decide(&req, &st, NOW)), "acct-b");
}

// ---- providers and bindings ----------------------------------------------

#[test]
fn chatgpt_needs_only_its_weekly_window() {
    let mut view = account("acct-g", Some(reading(10.0, 10.0)));
    view.refresh_adapter = "openai".into();
    view.routing_provider = "openai".into();
    view.quota.as_mut().unwrap().five_hour = None;
    view.quota.as_mut().unwrap().general_windows = Some(vec![view
        .quota
        .as_ref()
        .unwrap()
        .seven_day
        .clone()
        .unwrap()]);
    let mut req = request();
    req.provider = "openai".into();
    req.model = "gpt-6".into();
    req.affinity_model = "gpt-6".into();
    let st = state(vec![view, account("acct-claude", Some(reading(0.0, 0.0)))]);
    let decision = decide(&req, &st, NOW);
    assert_eq!(admitted(&decision), "acct-g");
    // Claude accounts are a different pool.
    assert!(decision.account_note("acct-claude").is_none());
}

#[test]
fn reported_topology_checks_every_period_and_window_kind_wins_over_duration() {
    let mut quota = reading(10.0, 10.0);
    let mut monthly = window(100.0, ResetTime::Missing, 43200);
    monthly.window_kind = Some("monthly".into());
    let mut session = window(0.0, ResetTime::Missing, 300);
    session.window_kind = Some("session".into());
    quota.general_windows = Some(vec![monthly, session]);
    assert!(
        quota.window(GeneralWindow::FiveHour).is_none(),
        "a 300-minute session is not a five-hour subscription period"
    );
    assert!(quota.window(GeneralWindow::Reported(300)).is_some());
    let mut view = account("acct-new", Some(quota));
    view.routing_provider = "new-vendor".into();
    view.refresh_adapter = "different-adapter".into();
    let mut req = request();
    req.provider = "new-vendor".into();
    req.model = "new-model".into();
    req.affinity_model = "new-model".into();
    let mut st = state(vec![view]);
    assert_eq!(
        refused(&decide(&req, &st, NOW)),
        RefusalCode::AccountPoolReserveLimited
    );
    st.roster.as_mut().unwrap().accounts[0]
        .quota
        .as_mut()
        .unwrap()
        .general_windows
        .as_mut()
        .unwrap()[0]
        .used_percent = 0.0;
    assert_eq!(admitted(&decide(&req, &st, NOW)), "acct-new");
    st.roster.as_mut().unwrap().accounts[0]
        .quota
        .as_mut()
        .unwrap()
        .general_windows = Some(vec![]);
    // A plan that reports no window at all isn't used up.
    let unmeasured = decide(&req, &st, NOW);
    assert_eq!(admitted(&unmeasured), "acct-new");
    assert_eq!(
        unmeasured.admission().unwrap().reason,
        AdmitReason::ColdUnmeasured
    );
}

#[test]
fn record_binding_prefers_the_default_record_then_smallest_id() {
    let mut view = account("acct-a", Some(reading(10.0, 10.0)));
    view.credentials = vec![
        CredentialRecord {
            credential_id: "oauth:anthropic:zed".into(),
            default_record: false,
            shared_copy: false,
            needs_reauth: false,
        },
        CredentialRecord {
            credential_id: "oauth:anthropic:abe".into(),
            default_record: false,
            shared_copy: false,
            needs_reauth: false,
        },
        CredentialRecord {
            credential_id: "oauth:anthropic".into(),
            default_record: true,
            shared_copy: false,
            needs_reauth: false,
        },
    ];
    let st = state(vec![view.clone()]);
    assert_eq!(
        decide(&request(), &st, NOW)
            .admission()
            .unwrap()
            .credential_id,
        "oauth:anthropic"
    );
    view.credentials.pop();
    let st = state(vec![view]);
    assert_eq!(
        decide(&request(), &st, NOW)
            .admission()
            .unwrap()
            .credential_id,
        "oauth:anthropic:abe"
    );
    // The record the runner names wins.
    let mut req = request();
    req.candidates = Some(striatum_core::accounts::RunnerCandidates {
        view_digest: "runner-view-1".into(),
        accounts: vec![striatum_core::accounts::CandidateRef {
            account_id: "acct-a".into(),
            credential_id: "oauth:anthropic:zed".into(),
        }],
    });
    assert_eq!(
        decide(&req, &st, NOW).admission().unwrap().credential_id,
        "oauth:anthropic:zed"
    );
}

#[test]
fn shared_copy_order_is_local_then_default_then_smallest_id_after_filtering() {
    let make = |id: &str, default_record, shared_copy, needs_reauth| CredentialRecord {
        credential_id: id.into(),
        default_record,
        shared_copy,
        needs_reauth,
    };
    for (records, expected) in [
        (
            vec![
                make("z-local", false, false, false),
                make("a-shared", true, true, false),
            ],
            "z-local",
        ),
        (
            vec![
                make("z-local", true, false, false),
                make("a-local", false, false, false),
            ],
            "z-local",
        ),
        (
            vec![
                make("z-local", false, false, false),
                make("a-local", false, false, false),
            ],
            "a-local",
        ),
        (
            vec![
                make("z-shared", true, true, false),
                make("a-shared", false, true, false),
            ],
            "z-shared",
        ),
        (
            vec![
                make("z-shared", false, true, false),
                make("a-shared", false, true, false),
            ],
            "a-shared",
        ),
        (
            vec![
                make("a-local", true, false, true),
                make("z-shared", false, true, false),
            ],
            "z-shared",
        ),
    ] {
        for rows in [records.clone(), records.into_iter().rev().collect()] {
            let mut view = account("acct-a", Some(reading(10.0, 10.0)));
            view.credentials = rows;
            let choice = decide(&request(), &state(vec![view]), NOW);
            assert_eq!(choice.admission().unwrap().credential_id, expected);
        }
    }
}

#[test]
fn shared_copy_preference_keeps_expiring_credit_and_exact_credential_requests() {
    use striatum_core::accounts::{decide_with_context, decision::CreditExpiry, AllocationContext};
    use striatum_core::quota::SpendBalance;

    let mut shared_account = account("acct-shared", Some(reading(10.0, 40.0)));
    let shared = shared_account.credentials[0].credential_id.clone();
    shared_account.credentials[0].shared_copy = true;
    shared_account.credentials[0].default_record = true;
    shared_account.credentials.push(CredentialRecord {
        credential_id: "local-login".into(),
        default_record: false,
        shared_copy: false,
        needs_reauth: false,
    });
    let mut st = state(vec![
        shared_account,
        account("acct-other", Some(reading(10.0, 10.0))),
    ]);
    assert_eq!(admitted(&decide(&request(), &st, NOW)), "acct-other");

    let credit = CreditExpiry {
        expires_at_ms: NOW + HOUR,
        remaining: SpendBalance {
            minor: 100,
            exponent: 2,
            unit: "USD".into(),
        },
    };
    let mut context = AllocationContext::default();
    context
        .credit_expiry_by_credential
        .insert(shared.clone(), credit.clone());
    let spending = decide_with_context(&request(), &st, NOW, &context);
    assert_eq!(admitted(&spending), "acct-shared");
    assert_eq!(spending.admission().unwrap().credential_id, shared);
    assert_eq!(spending.explanation.credit_expiry, Some(credit));

    let mut req = request();
    st.policy.account_request_principals = vec![req.principal.clone()];
    req.requested_account = Some(AccountRef::CredentialId(shared.clone()));
    let exact = decide(&req, &st, NOW);
    assert_eq!(
        exact.admission().unwrap().reason,
        AdmitReason::RequestedAccount
    );
    assert_eq!(exact.admission().unwrap().credential_id, shared);

    req.requested_account = Some(AccountRef::AccountId("acct-shared".into()));
    let account = decide(&req, &st, NOW);
    assert_eq!(
        account.admission().unwrap().reason,
        AdmitReason::RequestedAccount
    );
    assert_eq!(account.admission().unwrap().credential_id, "local-login");

    context.credit_expiry_by_credential.clear();
    context
        .credential_probe_notes
        .insert("local-login".into(), "check-local".into());
    let without_probe = decide_with_context(&req, &st, NOW, &context);
    assert_eq!(without_probe.admission().unwrap().credential_id, shared);
    assert_eq!(without_probe.explanation.credential_fence_probe, None);
}

#[test]
fn shared_copy_sticky_rebind_retains_the_account_when_the_reason_is_paid_credit() {
    use striatum_core::accounts::{decide_with_context, AllocationContext, CreditReading};

    let id = "acct-shared";
    let mut view = account(id, Some(reading(100.0, 10.0)));
    view.credentials[0].shared_copy = true;
    view.credentials.push(CredentialRecord {
        credential_id: "local-login".into(),
        default_record: false,
        shared_copy: false,
        needs_reauth: false,
    });
    let req = request();
    let mut st = state(vec![view]);
    st.affinity = Some(affinity(id, &req.affinity_model, 1));
    st.policy.paid_credits = true;
    let mut context = AllocationContext::default();
    context.credits.insert(
        id.into(),
        CreditReading {
            observed_at_ms: NOW,
            spendable: true,
            prepaid: true,
        },
    );
    let decision = decide_with_context(&req, &st, NOW, &context);
    let admission = decision.admission().unwrap();
    assert_eq!(admission.reason, AdmitReason::PaidCredits);
    assert_eq!(admission.credential_id, "local-login");
    assert_eq!(admission.quota_observed_at_ms, Some(NOW));
    assert!(matches!(admission.affinity, AffinityOutcome::New { .. }));
    assert!(decision.retains_account());
}

#[test]
fn every_decision_is_machine_readable() {
    let st = state(vec![account("acct-a", Some(reading(10.0, 10.0)))]);
    let decision = decide(&request(), &st, NOW);
    let value = serde_json::to_value(&decision).unwrap();
    assert_eq!(value["outcome"]["kind"], "admit");
    assert_eq!(value["outcome"]["reason"], "cold_scored");
    assert_eq!(value["explanation"]["policy_version"], 2);
    assert_eq!(value["explanation"]["accounts"][0]["account_id"], "acct-a");
    let back: Decision = serde_json::from_value(value).unwrap();
    assert_eq!(back, decision);
}

/// One account holds independent quota pools. A block on one pool restricts
/// only the models drawing on it; another pool's models stay selectable.
#[test]
fn an_exhausted_pool_leaves_the_other_pools_models_selectable() {
    let mut st = state(vec![account("acct-a", Some(reading(10.0, 10.0)))]);
    let mut gemini = fence(
        "acct-a",
        FenceScope::General(GeneralWindow::FiveHour),
        ResetTime::Missing,
    );
    gemini.pool = Some(PoolKey {
        window_minutes: Some(300),
        scope: striatum_core::accounts::PoolScope::EveryModel,
        name: Some("gemini".into()),
    });
    st.fences.push(gemini);
    let mut third_party = request();
    third_party.pool = Some("3p".into());
    assert_eq!(admitted(&decide(&third_party, &st, NOW)), "acct-a");
    let mut drawing = request();
    drawing.pool = Some("gemini".into());
    assert_eq!(
        refused(&decide(&drawing, &st, NOW)),
        RefusalCode::AccountPoolExhausted
    );
}

/// Pure allocation never expires confirmed quota evidence. The module grants
/// due probes by atomically claiming a separate clock before issuing a request.
#[test]
fn without_readings_a_quota_fence_does_not_expire_at_reset_or_retry_time() {
    let blocked = |block: striatum_core::accounts::Fence, at: i64| {
        let mut st = state(vec![account("acct-a", None)]);
        st.fences.push(block);
        decide(&request(), &st, at)
    };
    let mut whole = fence(
        "acct-a",
        FenceScope::General(GeneralWindow::FiveHour),
        ResetTime::Missing,
    );
    whole.pool = None;
    let check = NOW + 15 * MINUTE;
    assert_eq!(
        refused(&blocked(whole.clone(), check - 1)),
        RefusalCode::AccountPoolExhausted
    );
    assert_eq!(
        refused(&blocked(whole.clone(), check)),
        RefusalCode::AccountPoolExhausted
    );

    let mut hinted = whole.clone();
    hinted.retry_hint_ms = Some(NOW + 30 * MINUTE);
    assert_eq!(
        refused(&blocked(hinted.clone(), NOW + 29 * MINUTE)),
        RefusalCode::AccountPoolExhausted
    );
    assert_eq!(
        refused(&blocked(hinted, NOW + 30 * MINUTE)),
        RefusalCode::AccountPoolExhausted
    );

    let mut reset = whole;
    reset.reset = ResetTime::At(NOW + 10 * MINUTE);
    assert_eq!(
        refused(&blocked(reset.clone(), NOW + 10 * MINUTE)),
        RefusalCode::AccountPoolExhausted
    );
    assert_eq!(
        refused(&blocked(reset, NOW + 10 * MINUTE + 1000)),
        RefusalCode::AccountPoolExhausted
    );
}
