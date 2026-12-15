use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use subc_protocol::FrameType;

use super::super::{enrollment, DescribeCache};
use crate::broca_credentials::BrocaCredentials;
use crate::routing_v1::conformance_tests::{reserved, Harness};
use crate::routing_v1::effort_preview::{seed_for_test, test_graded};

const MODULE: &str = "thalamus-harness";
const HARNESS: &str = "antigravity";
const NOW: u64 = 1_800_000_000_000;
const HELLO_V1: &[u8] = include_bytes!(
    "../../../../fixtures/thalamus-antigravity-surfaces-v1/routing-hello-runner.json"
);
const HELLO_V2: &[u8] = include_bytes!(
    "../../../../fixtures/thalamus-antigravity-surfaces-v2/routing-hello-runner.json"
);
const NEON: &str = "antigravity-gemini-4-neon";
const NEON_ROUTE: &str = "google/antigravity-gemini-4-neon";
const NEON_PIN_HIGH: &str = "google/antigravity-gemini-4-neon:high";
const NEON_PIN_MEDIUM: &str = "google/antigravity-gemini-4-neon:medium";
const NEON_ROUTE_HIGH: &str = "google/antigravity-gemini-4-neon/high";
const CARBON: &str = "antigravity-gemini-4-carbon";
const CARBON_ROUTE: &str = "google/antigravity-gemini-4-carbon";
const CARBON_PIN_HIGH: &str = "google/antigravity-gemini-4-carbon:high";

fn catalog_row(module: &str, slot: Value) -> Value {
    json!({
        "module_id": module, "state": "running", "nonce_verified": true,
        "incarnation": format!("{module}-incarnation"), "spawn": 1,
        "role_declarations": {"routing/v1": slot}
    })
}

fn thalamus_catalog_row(bytes: &[u8]) -> Value {
    let runner: Value = serde_json::from_slice(bytes).unwrap();
    catalog_row(MODULE, json!({"runner": runner}))
}

#[test]
fn thalamus_hello_v2_enrolls_antigravity_with_submit_tool_and_final_text() {
    // The digest pins the imported v2 sample, so a producer-side change to the
    // published runner entry fails here instead of silently changing routing.
    assert_eq!(
        format!("{:x}", Sha256::digest(HELLO_V2)),
        "0a0d2575adbb71324ff56c3d0ef644477eb753ae1468799073d59fce241b85f0"
    );
    let mut credentials = BrocaCredentials::default();
    let mut cache = DescribeCache::default();
    cache.catalog(
        &json!([thalamus_catalog_row(HELLO_V1)]),
        &[],
        &mut credentials,
        NOW as i64,
    );
    let previous = credentials.runner_declarations[MODULE].clone();
    let connected = cache.catalog(
        &json!([thalamus_catalog_row(HELLO_V2)]),
        &[],
        &mut credentials,
        NOW as i64,
    );
    assert!(connected.contains(MODULE), "{connected:?}");
    assert_eq!(
        enrollment::enrolled(&[], &credentials)
            .into_iter()
            .map(|policy| policy.module)
            .collect::<Vec<_>>(),
        [MODULE]
    );

    let current = &credentials.runner_declarations[MODULE];
    assert_eq!(
        current.harnesses.as_deref().unwrap(),
        ["opencode2", "pi", "claude-code", HARNESS]
    );
    assert_eq!(current.default_harness, previous.default_harness);
    assert_eq!(current.starts_sessions, previous.starts_sessions);
    assert_eq!(
        current.follows_account_choice,
        previous.follows_account_choice
    );
    // The v1-to-v2 delta is exactly the Antigravity limits; every other
    // harness keeps the limits the v1 HELLO declared.
    for existing in previous.harnesses.as_deref().unwrap() {
        if existing.as_str() == HARNESS {
            continue;
        }
        assert_eq!(
            current.limits_for_harness(Some(existing)).unwrap(),
            previous.limits_for_harness(Some(existing)).unwrap(),
            "{existing}"
        );
    }
    let limits = current.limits_for_harness(Some(HARNESS)).unwrap();
    assert_eq!(limits.starts_sessions, Some(true));
    assert_eq!(
        serde_json::to_value(limits.capabilities).unwrap(),
        json!(["plans", "submit_tool", "final_text"])
    );
}

#[tokio::test]
async fn v2_antigravity_serves_pinned_mason_selects() {
    const BROCA_HELLO: &[u8] =
        include_bytes!("../../../../fixtures/broca-one-harness-1203/hello-routing-slot.json");
    const BROCA_DESCRIBE: &[u8] =
        include_bytes!("../../../../fixtures/broca-one-harness-1203/role-describe-serves.json");

    let _clock = crate::InjectedClock::set(NOW);
    let rig = Harness::new("antigravity-mason-pin-v2");
    rig.install_facts(&[
        crate::tests::fact("google", NEON),
        crate::tests::fact("google", CARBON),
    ]);
    // A pin names its effort explicitly, and pin validation checks the effort
    // against what the catalog publishes, so every pinned effort is published.
    seed_for_test(
        rig.store_path(),
        NEON_ROUTE,
        test_graded("low", &["low", "medium", "high"]),
    );
    seed_for_test(
        rig.store_path(),
        CARBON_ROUTE,
        test_graded("low", &["low", "high"]),
    );
    rig.edit_config(|config| {
        config["runners"] = json!([
            {"module":MODULE,"via_vault":true}, {"module":"broca","via_vault":true}
        ]);
        config["consumers"]["prefrontal.mason"] = json!({
            "owner":"prefrontal", "mode":"demand", "runners":[
                {"module":MODULE, "harness":HARNESS, "routes":[NEON_ROUTE_HIGH]},
                {"module":"broca"}
            ]
        });
    });

    let mut cache = DescribeCache::default();
    let shared = rig.credentials();
    {
        let mut credentials = shared.lock().unwrap();
        cache.catalog(
            &json!([
                thalamus_catalog_row(HELLO_V2),
                catalog_row("broca", serde_json::from_slice(BROCA_HELLO).unwrap())
            ]),
            &rig.operator_config().v1_runners(),
            &mut credentials,
            NOW as i64,
        );
        // Only Neon runs on the Thalamus side; Broca serves every Google model.
        let thalamus = json!({"capabilities":["serves"],"serves":{
            "generation":"enabled-antigravity-v2",
            "harnesses":{HARNESS:[{"provider":"google","models":[NEON]}]}
        }});
        assert!(cache.reply(MODULE, Some(&thalamus), &mut credentials, NOW as i64));
        let broca: Value = serde_json::from_slice(BROCA_DESCRIBE).unwrap();
        assert!(cache.reply("broca", Some(&broca), &mut credentials, NOW as i64));
    }

    let owner = rig.bind(reserved("prefrontal"), None).await;
    // The Mason consumer allowlists the Neon high route on the Thalamus runner,
    // so a Neon high pin needing submit_tool runs on Antigravity.
    let request = json!({
        "consumer":"prefrontal.mason", "pin":NEON_PIN_HIGH,
        "requirements":{"iq":30,"harness_capabilities":["submit_tool","plans"]}
    });
    let (ty, answer) = owner.call("route.select", &request).await;
    assert_eq!(ty, FrameType::Response, "neon high submit_tool: {answer}");
    assert_eq!(answer["result"]["runner"]["module"], MODULE, "{answer}");
    assert_eq!(answer["result"]["runner"]["harness"], HARNESS, "{answer}");
    assert_eq!(
        answer["result"]["route"],
        json!({"provider":"google","model":NEON,"variant":"high"}),
        "{answer}"
    );
    assert_eq!(answer["result"]["pin_outcome"], "pinned", "{answer}");

    // The same pinned route also admits callers that need final text, which
    // the v1 entry did not declare.
    let request = json!({
        "consumer":"prefrontal.mason", "pin":NEON_PIN_HIGH,
        "requirements":{"iq":30,"harness_capabilities":["final_text","plans"]}
    });
    let (ty, answer) = owner.call("route.select", &request).await;
    assert_eq!(ty, FrameType::Response, "neon high final_text: {answer}");
    assert_eq!(answer["result"]["runner"]["module"], MODULE, "{answer}");
    assert_eq!(answer["result"]["runner"]["harness"], HARNESS, "{answer}");
    assert_eq!(
        answer["result"]["route"],
        json!({"provider":"google","model":NEON,"variant":"high"}),
        "{answer}"
    );
    assert_eq!(answer["result"]["pin_outcome"], "pinned", "{answer}");

    // The rule is scoped to the Neon high route: another effort, and another
    // model the Thalamus side does not serve, both stay on Broca.
    for (pin, model, variant) in [
        (NEON_PIN_MEDIUM, NEON, "medium"),
        (CARBON_PIN_HIGH, CARBON, "high"),
    ] {
        let request = json!({
            "consumer":"prefrontal.mason", "pin":pin,
            "requirements":{"iq":30,"harness_capabilities":["submit_tool","plans"]}
        });
        let (ty, answer) = owner.call("route.select", &request).await;
        assert_eq!(ty, FrameType::Response, "{pin}: {answer}");
        assert_eq!(answer["result"]["runner"]["module"], "broca", "{answer}");
        assert_eq!(answer["result"]["runner"]["harness"], "broca", "{answer}");
        assert_eq!(
            answer["result"]["route"],
            json!({"provider":"google","model":model,"variant":variant}),
            "{answer}"
        );
        assert_eq!(answer["result"]["pin_outcome"], "pinned", "{answer}");
        println!("{pin} stays on Broca: {}", answer["result"]["runner"]);
    }
}
