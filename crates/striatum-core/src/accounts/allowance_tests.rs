use super::*;
use crate::accounts::{
    ConfirmationSource, CreditReading, ObservationSource, QuotaWindow, UnmeteredCharge,
    UnmeteredPoolReading,
};

const NOW: EpochMs = 1_800_000_000_000;
const ACCOUNT: &str = "fixture-account";
const RESET: EpochMs = NOW + 120_000;

fn quota(observed: EpochMs) -> QuotaReading {
    QuotaReading {
        observed_at_ms: Some(observed),
        error_class: None,
        stale: None,
        five_hour: None,
        seven_day: None,
        general_windows: Some(vec![QuotaWindow {
            used_percent: 5.0,
            measured_percent: None,
            raw_utilization: None,
            resets_at: ResetTime::At(RESET),
            window_minutes: 300,
            window_kind: None,
            source: ObservationSource::Poll,
        }]),
        scoped: ScopedList::Missing,
        pool_windows: None,
        unmetered_pools: Vec::new(),
    }
}

fn credit(value: Option<bool>) -> AllocationContext {
    let mut allocation = AllocationContext::default();
    if let Some(spendable) = value {
        allocation.credits.insert(
            ACCOUNT.into(),
            CreditReading {
                observed_at_ms: NOW,
                spendable,
                prepaid: spendable,
            },
        );
    }
    allocation
}

fn evidence<'a>(
    reading: Option<&'a QuotaReading>,
    topology_complete: bool,
    credit: &'a AllocationContext,
) -> AllowanceEvidence<'a> {
    AllowanceEvidence {
        account_id: ACCOUNT,
        model: "fixture-model",
        pool: None,
        reading,
        topology_complete,
        credit,
        fences: &[],
        other_blocks: &[],
    }
}

fn assert_unproven(reading: Option<&QuotaReading>, topology_complete: bool) {
    let policy = AllocatorPolicy::default();
    for (paid, expected) in [
        (Some(false), AllowanceState::Eligible),
        (Some(true), AllowanceState::Unknown),
        (None, AllowanceState::Unknown),
    ] {
        assert_eq!(
            evidence(reading, topology_complete, &credit(paid)).evaluate(NOW, &policy),
            expected,
            "paid path: {paid:?}"
        );
    }
}

#[test]
fn missing_reading_requires_a_known_off_paid_path() {
    assert_unproven(None, true);
}

#[test]
fn stale_reading_requires_a_known_off_paid_path() {
    assert_unproven(Some(&quota(NOW - 60 * 60_000)), true);
}

#[test]
fn partial_reading_requires_a_known_off_paid_path() {
    assert_unproven(Some(&quota(NOW)), false);
}

#[test]
fn current_headroom_passes_regardless_of_paid_path() {
    let policy = AllocatorPolicy::default();
    for paid in [None, Some(false), Some(true)] {
        assert_eq!(
            evidence(Some(&quota(NOW)), true, &credit(paid)).evaluate(NOW, &policy),
            AllowanceState::Eligible
        );
    }
}

#[test]
fn an_empty_reading_needs_positive_unmetered_evidence() {
    let policy = AllocatorPolicy::default();
    let mut reading = quota(NOW);
    reading.general_windows = Some(Vec::new());
    let allocation = credit(None);
    let evaluate = |reading: &QuotaReading| {
        AllowanceEvidence {
            model: "antigravity-gemini-fixture",
            ..evidence(Some(reading), true, &allocation)
        }
        .evaluate(NOW, &policy)
    };
    assert_eq!(evaluate(&reading), AllowanceState::Unknown);
    reading.unmetered_pools.push(UnmeteredPoolReading {
        pool: "gemini".into(),
        charge: UnmeteredCharge::Included,
    });
    assert_eq!(evaluate(&reading), AllowanceState::Eligible);
}

#[test]
fn off_evidence_expires_at_the_credit_age_limit_and_older_credit_is_not_off() {
    let policy = AllocatorPolicy::default();
    let mut allocation = credit(Some(false));
    let evaluate =
        |allocation: &AllocationContext| evidence(None, false, allocation).evaluate(NOW, &policy);
    allocation.credits.get_mut(ACCOUNT).unwrap().observed_at_ms = NOW - 15 * 60_000 + 1;
    assert_eq!(evaluate(&allocation), AllowanceState::Eligible);
    allocation.credits.get_mut(ACCOUNT).unwrap().observed_at_ms -= 1;
    assert_eq!(evaluate(&allocation), AllowanceState::Unknown);
    allocation.credits.get_mut(ACCOUNT).unwrap().observed_at_ms = NOW + 1;
    assert_eq!(evaluate(&allocation), AllowanceState::Unknown);
    allocation.credits.get_mut(ACCOUNT).unwrap().observed_at_ms = NOW;
    allocation.older_credit.insert(ACCOUNT.into(), None);
    assert_eq!(evaluate(&allocation), AllowanceState::Unknown);
}

#[test]
fn all_full_windows_count_even_if_they_have_the_same_period() {
    let policy = AllocatorPolicy::default();
    let allocation = credit(Some(true));
    let mut reading = quota(NOW);
    let windows = reading.general_windows.as_mut().unwrap();
    windows.push(QuotaWindow {
        used_percent: 100.0,
        ..windows[0].clone()
    });
    windows.push(QuotaWindow {
        resets_at: ResetTime::At(RESET + 10_000),
        ..windows[1].clone()
    });
    assert_eq!(
        evidence(Some(&reading), true, &allocation).evaluate(NOW, &policy),
        AllowanceState::Blocked {
            reset_at_ms: Some(RESET + 10_000)
        }
    );
    reading.general_windows.as_mut().unwrap()[2].resets_at = ResetTime::Missing;
    assert_eq!(
        evidence(Some(&reading), true, &allocation).evaluate(NOW, &policy),
        AllowanceState::Blocked { reset_at_ms: None }
    );
}

#[test]
fn only_newer_current_headroom_can_clear_a_quota_fence() {
    let policy = AllocatorPolicy::default();
    let allocation = credit(Some(true));
    let mut fence = Fence {
        account_id: ACCOUNT.into(),
        pool: None,
        recovery_set: vec![],
        observed_at_ms: NOW - 100,
        reset: ResetTime::At(RESET),
        retry_hint_ms: Some(NOW - 1),
        source: ConfirmationSource::BrocaAccountLimit,
    };
    let evaluate = |reading: &QuotaReading, fence: &Fence, blocks: &[Option<EpochMs>]| {
        AllowanceEvidence {
            fences: std::slice::from_ref(fence),
            other_blocks: blocks,
            ..evidence(Some(reading), true, &allocation)
        }
        .evaluate(NOW, &policy)
    };
    assert_eq!(
        evaluate(&quota(NOW - 100), &fence, &[]),
        AllowanceState::Blocked {
            reset_at_ms: Some(RESET)
        }
    );
    assert_eq!(evaluate(&quota(NOW), &fence, &[]), AllowanceState::Eligible);
    assert_eq!(
        evaluate(&quota(NOW), &fence, &[None]),
        AllowanceState::Blocked { reset_at_ms: None }
    );
    fence.reset = ResetTime::At(NOW - 1);
    assert_eq!(
        evaluate(&quota(NOW - 101), &fence, &[]),
        AllowanceState::Blocked { reset_at_ms: None }
    );
}
