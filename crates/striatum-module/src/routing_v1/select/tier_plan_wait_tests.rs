use super::*;
use cortexkit_role_routing::service_tier::ServiceTier;

#[test]
fn a_plan_wait_still_holds_back_metered_use_at_a_tier_with_no_plan() {
    let mut trace = TierTrace::default();
    let full = |retry| Refusal::no_route(NoRouteReason::ConcurrencyFull, Some(retry));
    assert!(trace
        .remember_plan_wait(ServiceTier::Fast, full(31_000))
        .is_some());
    assert!(
        !trace.holds_metered(),
        "a full route need not be a suitable plan"
    );

    trace.plan_capacity = Some(PlanCapacity::Accounts);
    assert!(trace
        .remember_plan_wait(ServiceTier::Fast, full(31_000))
        .is_none());
    assert!(trace.holds_metered());

    let no_plan = Refusal::no_route(NoRouteReason::NoAvailableModel, None);
    assert!(trace
        .remember_plan_wait(ServiceTier::Standard, no_plan)
        .is_some());
    assert!(trace.holds_metered());
    let wait = trace.plan_wait.unwrap();
    assert!(matches!(wait.capacity, PlanCapacity::Accounts));
    assert_eq!(wait.tier, ServiceTier::Fast);
    assert_eq!(wait.refusal.wait_until_ms(), Some(31_000));
}
