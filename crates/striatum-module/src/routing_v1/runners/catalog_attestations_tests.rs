use serde_json::json;

use super::CatalogAttestations;

#[test]
fn catalog_attestation_continuity_keeps_only_live_marks_and_expected_target() {
    let mut cache = CatalogAttestations::default();
    let mut running = json!([
        {"module_id":"managed", "state":"running", "nonce_verified":true, "first_party":false,
            "origin":"other", "incarnation":"old", "spawn":7, "approved_declarations_digest":"old",
            "role_declarations":{"routing/v1":{"runner":{"harnesses":["old"]}}}},
        {"module_id":"first-party", "first_party":true, "incarnation":"legacy", "spawn":3}
    ]);
    let original = running.clone();
    cache.apply(&mut running);
    assert_eq!(running, original);

    for state in ["restarting", "restarting", "starting"] {
        let mut transition = json!([
            {"module_id":"managed", "state":state, "ready":false,
                "role_declarations":{"routing/v1":{"runner":{"harnesses":["current"]}}}},
            {"module_id":"first-party", "state":state, "ready":false},
            {"module_id":"new", "state":state, "ready":false, "nonce_verified":true, "spawn":9}
        ]);
        cache.apply(&mut transition);
        assert_eq!(
            transition,
            json!([
                {"module_id":"managed", "state":state, "ready":false,
                    "role_declarations":{"routing/v1":{"runner":{"harnesses":["current"]}}},
                    "nonce_verified":true, "first_party":false, "incarnation":"old", "spawn":7},
                {"module_id":"first-party", "state":state, "ready":false,
                    "first_party":true, "incarnation":"legacy", "spawn":3},
                {"module_id":"new", "state":state, "ready":false}
            ])
        );
    }

    let mut replacement = json!([
        {"module_id":"managed", "state":"running", "nonce_verified":false,
            "incarnation":"new", "spawn":8}
    ]);
    let original = replacement.clone();
    cache.apply(&mut replacement);
    assert_eq!(replacement, original);
    let mut next_restart = json!([{"module_id":"managed", "state":"restarting"}]);
    cache.apply(&mut next_restart);
    assert_eq!(
        next_restart,
        json!([
            {"module_id":"managed", "state":"restarting", "nonce_verified":false,
                "incarnation":"new", "spawn":8}
        ])
    );
}

#[test]
fn absent_or_gone_catalog_entries_end_attestation_continuity() {
    let mut cache = CatalogAttestations::default();
    for mut gone in [json!([]), json!([{"module_id":"runner", "state":"failed"}])] {
        cache.apply(&mut json!([
            {"module_id":"runner", "state":"running", "nonce_verified":true, "spawn":1}
        ]));
        let original = gone.clone();
        cache.apply(&mut gone);
        assert_eq!(gone, original);
        let mut later = json!([{"module_id":"runner", "state":"restarting"}]);
        let original = later.clone();
        cache.apply(&mut later);
        assert_eq!(later, original);
    }
}
