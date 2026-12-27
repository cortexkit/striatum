use super::{Rig, RouteStateUpdate, SqliteRouteStateStore};
use striatum_core::route_state_store::CredentialRefusal;
use striatum_core::{RouteId, RouteStateStore};
use striatum_store::AccountRouteFence;

const NOW: i64 = 1_000;
const UNTIL: i64 = 6_000;

fn small() -> RouteId<&'static str> {
    RouteId::from_parts("p", "team", Some("small"))
}

fn slash() -> RouteId<&'static str> {
    RouteId::from_parts("p", "team/small", None)
}

fn wall() -> RouteStateUpdate {
    RouteStateUpdate {
        cooldown_until: Some(UNTIL as f64),
        observed_at_ms: Some(NOW),
        unscoped_wall: true,
        ..Default::default()
    }
}

fn hold_route(store: &SqliteRouteStateStore, route: RouteId<&str>) {
    store
        .update_route_state(
            &route.legacy_route_key(),
            &route.capacity().legacy_capacity_key(),
            &wall(),
        )
        .unwrap();
}

fn hold_account(store: &SqliteRouteStateStore, model: &str) {
    store
        .record_account_route_fence(&AccountRouteFence {
            provider: "p".into(),
            credential_id: "fixture-login".into(),
            model: model.into(),
            until_ms: UNTIL,
            decision_id: String::new(),
            recorded_at: NOW,
        })
        .unwrap();
}

fn hold_provider_and_login(store: &SqliteRouteStateStore) {
    // Distinguish the provider observation from the independent route walls
    // so they are not treated as inherited copies of the provider wall.
    let provider_wall = RouteStateUpdate {
        observed_at_ms: Some(NOW - 1),
        ..wall()
    };
    store
        .record_provider_cooldown("p", "p/unrelated", "p/unrelated", &provider_wall)
        .unwrap();
    store
        .record_credential_entitlement_fence(
            &CredentialRefusal {
                provider_id: "p".into(),
                credential_id: "fixture-login".into(),
                code: "credential_refused".into(),
            },
            None,
            NOW,
        )
        .unwrap();
}

fn cooldown(store: &SqliteRouteStateStore, route: RouteId<&str>) -> Option<f64> {
    store
        .build_snapshot_at_for_test(NOW as f64, NOW)
        .unwrap()
        .route_state(route)
        .unwrap()
        .cooldown_until
}

fn spelling_cooldown(store: &SqliteRouteStateStore, key: &str) -> Option<f64> {
    store
        .build_snapshot_at_for_test(NOW as f64, NOW)
        .unwrap()
        .unresolved_routes[key]
        .state
        .cooldown_until
}

fn account_models(store: &SqliteRouteStateStore) -> Vec<String> {
    store
        .account_route_fences(NOW)
        .unwrap()
        .into_iter()
        .map(|fence| fence.model)
        .collect()
}

fn provider_exemptions(store: &SqliteRouteStateStore) -> Vec<String> {
    store
        .fence_rechecks()
        .unwrap()
        .into_iter()
        .find(|fence| fence.kind == "provider" && fence.provider == "p")
        .unwrap()
        .cleared_models
}

#[test]
fn colon_clear_selects_only_the_effort_when_the_slash_spelling_collides() {
    let rig = Rig::new("clear-effort-with-collision");
    let store = rig.open();
    let large = RouteId::from_parts("p", "team", Some("large"));
    for route in [small(), slash(), large] {
        hold_route(&store, route);
    }
    hold_account(&store, "team");
    hold_account(&store, "team/small");
    hold_provider_and_login(&store);

    let error = store
        .clear_route_cooldowns("p/team/small")
        .err()
        .expect("the shared slash spelling must be refused");
    assert!(error.to_string().contains("ambiguous"));
    for route in [small(), slash(), large] {
        assert_eq!(cooldown(&store, route), Some(UNTIL as f64));
    }
    assert_eq!(account_models(&store), ["team", "team/small"]);
    assert!(provider_exemptions(&store).is_empty());
    assert_eq!(store.credential_entitlement_fences().unwrap().len(), 1);

    let cleared = store
        .clear_route_cooldowns("p/team:small")
        .unwrap()
        .unwrap();
    assert_eq!(cleared.route_key, "p/team/small");
    assert_eq!(cleared.routes.len(), 1);
    assert_eq!(cleared.routes[0].0, "p/team/small");
    assert_eq!(cleared.routes[0].1.cooldown_until, Some(UNTIL as f64));
    assert_eq!(cooldown(&store, small()), None);
    assert_eq!(cooldown(&store, slash()), Some(UNTIL as f64));
    assert_eq!(cooldown(&store, large), Some(UNTIL as f64));
    assert_eq!(cleared.account_fences.len(), 1);
    assert_eq!(cleared.account_fences[0].model, "team");
    assert_eq!(account_models(&store), ["team/small"]);
    assert_eq!(provider_exemptions(&store), ["team"]);
    assert!(store.credential_entitlement_fences().unwrap().is_empty());
}

#[test]
fn colon_clear_does_not_clear_a_lone_slash_model_or_its_fences() {
    let rig = Rig::new("clear-lone-slash-model");
    let store = rig.open();
    hold_route(&store, slash());
    hold_account(&store, "team/small");
    hold_provider_and_login(&store);
    assert_eq!(cooldown(&store, slash()), Some(UNTIL as f64));
    assert_eq!(account_models(&store), ["team/small"]);
    assert!(provider_exemptions(&store).is_empty());
    assert_eq!(store.credential_entitlement_fences().unwrap().len(), 1);

    let cleared = store.clear_route_cooldowns("p/team:small").unwrap();
    assert_eq!(
        (
            cleared.map(|clear| clear.route_key),
            cooldown(&store, slash()),
            account_models(&store),
            provider_exemptions(&store),
            store.credential_entitlement_fences().unwrap().len(),
        ),
        (
            None,
            Some(UNTIL as f64),
            vec!["team/small".to_owned()],
            Vec::<String>::new(),
            1,
        ),
    );
}

#[test]
fn colon_clear_preserves_the_singleton_for_the_shared_slash_spelling() {
    let rig = Rig::new("clear-effort-keep-slash-singleton");
    let store = rig.open();
    hold_route(&store, small());
    hold_route(&store, slash());
    store
        .update_route_state("p/team/small", "q/unrelated", &wall())
        .unwrap();

    store
        .clear_route_cooldowns("p/team:small")
        .unwrap()
        .unwrap();

    assert_eq!(cooldown(&store, small()), None);
    assert_eq!(cooldown(&store, slash()), Some(UNTIL as f64));
    assert_eq!(
        spelling_cooldown(&store, "p/team/small"),
        Some(UNTIL as f64)
    );
}

#[test]
fn colon_clear_uses_the_original_singleton_instead_of_falling_back() {
    let rig = Rig::new("clear-original-colon-singleton");
    let store = rig.open();
    hold_route(&store, small());
    store
        .update_route_state("p/team:small", "q/unrelated", &wall())
        .unwrap();
    assert_eq!(
        spelling_cooldown(&store, "p/team:small"),
        Some(UNTIL as f64)
    );

    let cleared = store
        .clear_route_cooldowns("p/team:small")
        .unwrap()
        .unwrap();

    assert_eq!(cleared.route_key, "p/team:small");
    assert_eq!(spelling_cooldown(&store, "p/team:small"), None);
    assert_eq!(cooldown(&store, small()), Some(UNTIL as f64));
}

#[test]
fn colon_clear_uses_the_literal_model_instead_of_falling_back() {
    let rig = Rig::new("clear-literal-colon-model");
    let store = rig.open();
    let literal = RouteId::from_parts("p", "team:small", None);
    for route in [literal, small(), slash()] {
        hold_route(&store, route);
    }
    for model in ["team:small", "team", "team/small"] {
        hold_account(&store, model);
    }
    hold_provider_and_login(&store);

    let cleared = store
        .clear_route_cooldowns("p/team:small")
        .unwrap()
        .unwrap();

    assert_eq!(cleared.route_key, "p/team:small");
    assert_eq!(cooldown(&store, literal), None);
    assert_eq!(cooldown(&store, small()), Some(UNTIL as f64));
    assert_eq!(cooldown(&store, slash()), Some(UNTIL as f64));
    assert_eq!(account_models(&store), ["team", "team/small"]);
    assert_eq!(provider_exemptions(&store), ["team:small"]);
}

#[test]
fn base_clear_clears_all_its_efforts_and_leaves_other_models() {
    let rig = Rig::new("clear-route-base-efforts");
    let store = rig.open();
    let large = RouteId::from_parts("p", "team", Some("large"));
    let literal = RouteId::from_parts("p", "team:small", None);
    for route in [small(), large, slash(), literal] {
        hold_route(&store, route);
    }

    let cleared = store.clear_route_cooldowns("p/team").unwrap().unwrap();

    assert_eq!(cleared.route_key, "p/team");
    assert_eq!(cleared.routes.len(), 2);
    assert_eq!(cooldown(&store, small()), None);
    assert_eq!(cooldown(&store, large), None);
    assert_eq!(cooldown(&store, slash()), Some(UNTIL as f64));
    assert_eq!(cooldown(&store, literal), Some(UNTIL as f64));
}
