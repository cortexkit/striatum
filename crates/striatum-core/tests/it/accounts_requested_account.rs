//! How `requested_account` and a lost login act on a conversation that already
//! has an account.

#[path = "../accounts_support/mod.rs"]
mod accounts_support;

use accounts_support::*;
use striatum_core::accounts::{
    decide_with_context, AccountRef, AccountRequest, AccountStrategy, AdmitReason, AffinityNote,
    AffinityOutcome, AllocationContext, AllocatorState, CandidateRef, CredentialRecord, Decision,
    FenceScope, GeneralWindow, InvalidationReason, Outcome, PrincipalExclusion,
    RequestedAccountIgnored, RequestedAccountNote, ResetTime, RunnerCandidates,
};

const LOCAL: &str = "zz-local-login";

fn record(id: &str) -> CredentialRecord {
    CredentialRecord {
        credential_id: id.into(),
        default_record: false,
        shared_copy: false,
        needs_reauth: false,
    }
}

/// Fixed order names acct-a first, but the conversation runs on acct-b.
fn ordered(a_week: f64, b_week: f64) -> AllocatorState {
    let mut st = state(vec![
        account("acct-a", Some(reading(10.0, a_week))),
        account("acct-b", Some(reading(10.0, b_week))),
    ]);
    st.policy.strategy = AccountStrategy::Ordered;
    st.policy.account_order = vec!["acct-a".into(), "acct-b".into()];
    st.affinity = Some(affinity("acct-b", &request().affinity_model, 3));
    st
}

/// [`ordered`], with a second login on acct-b.
fn two_logins() -> AllocatorState {
    let mut st = ordered(10.0, 10.0);
    logins(&mut st).push(record(LOCAL));
    st
}

fn logins(st: &mut AllocatorState) -> &mut Vec<CredentialRecord> {
    &mut st.roster.as_mut().unwrap().accounts[1].credentials
}

fn grant(st: &mut AllocatorState) {
    st.policy.account_request_principals = vec![request().principal];
}

fn requesting(target: AccountRef) -> AccountRequest {
    AccountRequest {
        requested_account: Some(target),
        ..request()
    }
}

fn by_account(id: &str) -> AccountRef {
    AccountRef::AccountId(id.into())
}

fn by_login(id: &str) -> AccountRef {
    AccountRef::CredentialId(id.into())
}

fn context(edit: impl FnOnce(&mut AllocationContext)) -> AllocationContext {
    let mut context = AllocationContext::default();
    edit(&mut context);
    context
}

fn login(decision: &Decision) -> (&str, &str) {
    let admission = decision
        .admission()
        .unwrap_or_else(|| panic!("expected admission, got {:?}", decision.outcome));
    (&admission.account_id, &admission.credential_id)
}

fn noted_login(decision: &Decision) -> Option<&str> {
    let account = login(decision).0;
    decision
        .account_note(account)
        .expect("the chosen account is explained")
        .credential_id
        .as_deref()
}

/// Everything but the note about the request equals a decision without one.
fn assert_like_no_request(
    decision: &Decision,
    absent: &Decision,
    reason: RequestedAccountIgnored,
    case: &str,
) {
    assert_eq!(
        decision.explanation.requested_account,
        Some(RequestedAccountNote::Ignored { reason }),
        "{case}"
    );
    let mut rest = decision.clone();
    rest.explanation.requested_account = None;
    assert_eq!(&rest, absent, "{case}");
}

#[test]
fn an_ignored_request_leaves_a_fixed_order_chat_as_if_it_was_absent() {
    use RequestedAccountIgnored::{NotEligible, NotGranted, OutsideFactor};
    let contexts = [
        ("next turn", context(|_| {})),
        ("live run", context(|it| it.mid_run = true)),
        ("moved work", context(|it| it.finishes_work = true)),
        ("reassignment", context(|it| it.reassigning = true)),
        (
            "short pause",
            context(|it| {
                it.route_fenced = ["acct-b".to_string()].into();
                it.pinned_backoff_until_ms = Some(NOW + 3_000);
            }),
        ),
    ];
    for (granted, a_week, b_week, target, reason) in [
        (false, 10.0, 10.0, by_account("acct-a"), NotGranted),
        (false, 10.0, 10.0, by_account("acct-b"), NotGranted),
        (
            false,
            10.0,
            10.0,
            by_login(&credential_id("acct-a")),
            NotGranted,
        ),
        (
            false,
            10.0,
            10.0,
            by_login(&credential_id("acct-b")),
            NotGranted,
        ),
        (true, 10.0, 10.0, by_account("acct-missing"), NotEligible),
        (true, 99.5, 10.0, by_account("acct-a"), NotEligible),
        (true, 10.0, 70.0, by_account("acct-b"), OutsideFactor),
    ] {
        for (name, context) in &contexts {
            // The pause makes acct-b ineligible before its score counts.
            if *name == "short pause" && reason == OutsideFactor {
                continue;
            }
            let case = format!("{name}, {target:?}");
            let mut st = ordered(a_week, b_week);
            if granted {
                grant(&mut st);
            }
            logins(&mut st)[0].shared_copy = true;
            logins(&mut st).push(record(LOCAL));
            let absent = decide_with_context(&request(), &st, NOW, context);
            match &absent.outcome {
                Outcome::Hold(hold) => assert_eq!(hold.account_id, "acct-b", "{case}"),
                _ => assert_eq!(login(&absent).0, "acct-b", "{case}"),
            }
            let decision = decide_with_context(&requesting(target.clone()), &st, NOW, context);
            assert_like_no_request(&decision, &absent, reason, &case);
        }
    }
}

#[test]
fn only_an_honoured_login_request_keeps_a_shared_copy_from_the_local_login() {
    let shared = credential_id("acct-b");
    for strategy in [
        AccountStrategy::Sticky,
        AccountStrategy::Hybrid,
        AccountStrategy::Ordered,
    ] {
        let mut st = two_logins();
        st.policy.strategy = strategy;
        logins(&mut st)[0].shared_copy = true;
        let next = context(|_| {});
        let absent = decide_with_context(&request(), &st, NOW, &next);
        assert_eq!(login(&absent), ("acct-b", LOCAL));
        assert_eq!(noted_login(&absent), Some(LOCAL));

        let exact = requesting(by_login(&shared));
        let ignored = decide_with_context(&exact, &st, NOW, &next);
        assert_like_no_request(
            &ignored,
            &absent,
            RequestedAccountIgnored::NotGranted,
            &format!("{strategy:?}"),
        );

        grant(&mut st);
        let honoured = decide_with_context(&exact, &st, NOW, &next);
        assert_eq!(login(&honoured), ("acct-b", shared.as_str()));
        assert_eq!(noted_login(&honoured), Some(shared.as_str()));
        assert_eq!(
            honoured.explanation.requested_account,
            Some(RequestedAccountNote::Honoured {
                account_id: "acct-b".into()
            })
        );
        assert_eq!(
            honoured.admission().unwrap().affinity,
            AffinityOutcome::Retained {
                pin_id: "pin-acct-b".into(),
                pin_generation: 3
            }
        );
    }
}

/// Outside fixed order an existing affinity outranks even a valid request.
#[test]
fn a_valid_request_for_another_account_does_not_move_a_sticky_chat() {
    for strategy in [AccountStrategy::Sticky, AccountStrategy::Hybrid] {
        for target in [by_account("acct-a"), by_login(&credential_id("acct-a"))] {
            let mut st = two_logins();
            st.policy.strategy = strategy;
            logins(&mut st)[0].shared_copy = true;
            grant(&mut st);
            let decision = decide_with_context(&requesting(target), &st, NOW, &context(|_| {}));
            assert_eq!(login(&decision), ("acct-b", LOCAL));
            assert_eq!(decision.explanation.requested_account, None);
        }
    }
}

#[test]
fn a_valid_request_for_the_same_account_retains_a_fixed_order_chat() {
    let pinned = credential_id("acct-b");
    let mut st = two_logins();
    grant(&mut st);
    // The pin isn't on the account's default login.
    logins(&mut st)[1].default_record = true;
    logins(&mut st)[0].default_record = false;
    for (target, expected) in [
        (by_account("acct-b"), pinned.as_str()),
        (by_login(&pinned), pinned.as_str()),
        (by_login(LOCAL), LOCAL),
    ] {
        for mid_run in [false, true] {
            let decision = decide_with_context(
                &requesting(target.clone()),
                &st,
                NOW,
                &context(|it| it.mid_run = mid_run),
            );
            assert_eq!(login(&decision), ("acct-b", expected), "{target:?}");
            assert_eq!(noted_login(&decision), Some(expected));
            let admission = decision.admission().unwrap();
            assert_eq!(admission.reason, AdmitReason::RequestedAccount);
            assert!(decision.retains_account(), "{target:?}");
            assert_eq!(
                matches!(admission.affinity, AffinityOutcome::Retained { .. }),
                expected == pinned,
                "{target:?}"
            );
        }
    }
    let moved = decide_with_context(
        &requesting(by_account("acct-a")),
        &st,
        NOW,
        &context(|_| {}),
    );
    assert_eq!(login(&moved).0, "acct-a");
    assert_eq!(
        moved.admission().unwrap().reason,
        AdmitReason::RequestedAccount
    );
    assert!(!moved.retains_account());
}

#[test]
fn the_account_note_names_the_retained_login() {
    let mut st = two_logins();
    logins(&mut st)[0].default_record = false;
    logins(&mut st)[1].default_record = true;
    let pinned = credential_id("acct-b");
    for context in [
        context(|_| {}),
        context(|it| it.mid_run = true),
        context(|it| it.renewal = true),
        context(|it| it.renewal_without_run = true),
    ] {
        let decision = decide_with_context(&request(), &st, NOW, &context);
        assert_eq!(login(&decision), ("acct-b", pinned.as_str()));
        assert_eq!(noted_login(&decision), Some(pinned.as_str()));
    }
}

type Edit = fn(&mut AllocatorState, &mut AccountRequest);

/// Ways in which only the pinned login of acct-b becomes unusable.
const LOST_LOGIN: [(&str, Edit); 4] = [
    ("removed", |st, _| {
        logins(st).remove(0);
    }),
    ("signed out", |st, _| logins(st)[0].needs_reauth = true),
    ("not offered", |_, request| {
        request.candidates = Some(RunnerCandidates {
            view_digest: "runner-view-1".into(),
            accounts: vec![
                CandidateRef {
                    account_id: "acct-a".into(),
                    credential_id: credential_id("acct-a"),
                },
                CandidateRef {
                    account_id: "acct-b".into(),
                    credential_id: LOCAL.into(),
                },
            ],
        });
    }),
    ("refused for this caller", |st, request| {
        st.principal_exclusions.push(PrincipalExclusion {
            principal: request.principal.clone(),
            credential_id: credential_id("acct-b"),
            runner_view_digest: "runner-view-1".into(),
            roster_view_digest: "roster-1".into(),
            recorded_at_ms: NOW - MINUTE,
        });
    }),
];

#[test]
fn fixed_order_keeps_the_account_when_only_the_pinned_login_is_lost() {
    for (case, lose) in LOST_LOGIN {
        let mut st = two_logins();
        let mut req = request();
        lose(&mut st, &mut req);
        let next = context(|_| {});
        let kept = decide_with_context(&req, &st, NOW, &next);
        assert_eq!(login(&kept), ("acct-b", LOCAL), "{case}");
        assert_eq!(noted_login(&kept), Some(LOCAL), "{case}");
        assert!(kept.retains_account(), "{case}");
        assert!(
            matches!(
                kept.admission().unwrap().affinity,
                AffinityOutcome::New {
                    pin_generation: 4,
                    previous: Some(_)
                }
            ),
            "{case}"
        );

        req.requested_account = Some(by_account("acct-a"));
        let ignored = decide_with_context(&req, &st, NOW, &next);
        assert_like_no_request(&ignored, &kept, RequestedAccountIgnored::NotGranted, case);

        // Live or recovered work follows the earlier rules, as does a login
        // with nothing to take its place.
        for (state, context) in [
            ("live run", context(|it| it.mid_run = true)),
            ("moved work", context(|it| it.finishes_work = true)),
            ("reassignment", context(|it| it.reassigning = true)),
            (
                "paused account",
                context(|it| it.route_fenced = ["acct-b".to_string()].into()),
            ),
            (
                "login under test",
                context(|it| {
                    it.credential_probe_notes
                        .insert(LOCAL.into(), "being tested".into());
                }),
            ),
        ] {
            let decision = decide_with_context(&req, &st, NOW, &context);
            assert_eq!(login(&decision).0, "acct-a", "{case}, {state}");
        }
    }
}

#[test]
fn fixed_order_leaves_an_account_whose_other_login_is_not_fully_eligible() {
    let without: [(&str, Edit); 7] = [
        ("signed out", |st, _| {
            logins(st).last_mut().unwrap().needs_reauth = true
        }),
        ("no candidate", |_, request| {
            request.candidates = Some(candidates(&["acct-a"]));
        }),
        ("confirmed block", |st, _| {
            st.fences.push(fence(
                "acct-b",
                FenceScope::General(GeneralWindow::SevenDay),
                ResetTime::At(NOW + HOUR),
            ));
        }),
        ("inside the reserve", |st, _| {
            st.roster.as_mut().unwrap().accounts[1].quota = Some(reading(10.0, 99.5));
        }),
        ("another model", |st, _| {
            st.affinity.as_mut().unwrap().affinity_model = "claude-opus-5-5".into();
        }),
        ("idle too long", |st, _| {
            let pin = st.affinity.as_mut().unwrap();
            pin.expires_at_ms = NOW;
            pin.lease_active = false;
        }),
        ("whole account gone", |st, _| {
            st.roster.as_mut().unwrap().accounts.remove(1);
        }),
    ];
    for (case, edit) in without {
        let mut st = two_logins();
        let mut req = request();
        logins(&mut st).remove(0);
        edit(&mut st, &mut req);
        let decision = decide_with_context(&req, &st, NOW, &context(|_| {}));
        assert_eq!(login(&decision).0, "acct-a", "{case}");
        assert!(
            matches!(
                decision.explanation.affinity,
                AffinityNote::Invalidated { .. }
            ),
            "{case}"
        );
    }
    let mut st = two_logins();
    logins(&mut st).remove(0);
    let kept = context(|it| it.keep_free_percent = 95.0);
    st.roster.as_mut().unwrap().accounts[0].quota = Some(reading(0.0, 0.0));
    let decision = decide_with_context(&request(), &st, NOW, &kept);
    assert_eq!(login(&decision).0, "acct-a", "a kept share closes acct-b");
    assert!(matches!(
        decision.explanation.affinity,
        AffinityNote::Invalidated {
            reason: InvalidationReason::IdentityWithdrawn,
            ..
        }
    ));
}
