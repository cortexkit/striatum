use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use subc_protocol::FrameType;

use super::super::DescribeCache;
use crate::routing_v1::conformance_tests::{reserved, Harness};

const MODULE: &str = "thalamus-harness";
const NOW: u64 = 1_800_000_000_000;
const BEFORE: &[u8] = include_bytes!(
    "../../../../fixtures/thalamus-antigravity-surfaces-v2/routing-hello-runner.json"
);
const HELLO: &[u8] =
    include_bytes!("../../../../fixtures/thalamus-routing-runner-serves-v3/all-harnesses.json");
const PI_ONLY: &[u8] =
    include_bytes!("../../../../fixtures/thalamus-routing-pi-one-off-v1/all-harnesses.json");
const HARNESSES: [&str; 4] = ["opencode2", "pi", "claude-code", "antigravity"];

/// Ask for a task without tools and with an output limit on each harness in
/// turn, with the runner declaring `hello`.
async fn one_off_on_each(hello: &[u8]) -> Vec<(FrameType, Value)> {
    let _clock = crate::InjectedClock::set(NOW);
    let rig = Harness::new("thalamus-equal-harnesses");
    rig.install_facts(&[crate::tests::fact("google", "example-model")]);
    rig.edit_config(|config| {
        config["runners"] = json!([{"module":MODULE,"via_vault":true}]);
        config["consumers"]["prefrontal.sidekick"] = json!({"owner":"prefrontal", "mode":"demand"});
    });
    let runner: Value = serde_json::from_slice(hello).unwrap();
    let catalog = json!([{
        "module_id": MODULE, "state": "running", "nonce_verified": true,
        "incarnation": "equal-harnesses", "spawn": 1,
        "role_declarations": {"routing/v1": {"runner": runner}}
    }]);
    let served = json!([{"provider":"google","models":["example-model"]}]);
    let describe = json!({"capabilities":["serves"],"serves":{
        "generation":"equal-harnesses",
        "harnesses":HARNESSES
            .iter()
            .map(|harness| (harness.to_string(), served.clone()))
            .collect::<serde_json::Map<_, _>>()
    }});
    let mut cache = DescribeCache::default();
    {
        let shared = rig.credentials();
        let mut credentials = shared.lock().unwrap();
        cache.catalog(
            &catalog,
            &rig.operator_config().v1_runners(),
            &mut credentials,
            NOW as i64,
        );
        assert!(cache.reply(MODULE, Some(&describe), &mut credentials, NOW as i64));
    }
    let owner = rig.bind(reserved("prefrontal"), None).await;
    let mut answers = Vec::new();
    for harness in HARNESSES {
        let request = json!({
            "consumer":"prefrontal.sidekick", "harness":harness, "runners":[MODULE],
            "requirements":{"iq":0,"tools":"none","max_output_tokens":4_000}
        });
        answers.push(owner.call("route.select", &request).await);
    }
    answers
}

#[tokio::test]
async fn every_harness_takes_a_task_without_tools() {
    assert_eq!(
        format!("{:x}", Sha256::digest(HELLO)),
        "01801d9f365a0ee029dfc0c69df00fadf7ed3debdfd3f9aa9be06231406adef3"
    );
    for (harness, (frame, answer)) in HARNESSES.iter().zip(one_off_on_each(HELLO).await) {
        assert_eq!(frame, FrameType::Response, "{harness}: {answer}");
        assert_eq!(answer["result"]["runner"]["harness"], *harness, "{answer}");
    }

    // Pi and Antigravity didn't offer it before.
    for (harness, (frame, answer)) in HARNESSES.iter().zip(one_off_on_each(BEFORE).await) {
        if matches!(*harness, "pi" | "antigravity") {
            assert_eq!(frame, FrameType::Error, "{harness}: {answer}");
            assert_eq!(
                answer["detail"]["reason"], "harness_unavailable",
                "{harness}: {answer}"
            );
        } else {
            assert_eq!(frame, FrameType::Response, "{harness}: {answer}");
        }
    }
}

/// The version of Third-Party Harnesses between the two above: Pi takes tasks
/// without tools already, Antigravity doesn't yet.
#[tokio::test]
async fn pi_takes_a_task_without_tools_before_antigravity_does() {
    assert_eq!(
        format!("{:x}", Sha256::digest(PI_ONLY)),
        "6b800c310338d02b21f047c0b5a5316fe3dc59646709095cff66c00698bc4779"
    );
    for (harness, (frame, answer)) in HARNESSES.iter().zip(one_off_on_each(PI_ONLY).await) {
        if *harness == "antigravity" {
            assert_eq!(frame, FrameType::Error, "{harness}: {answer}");
            assert_eq!(
                answer["detail"]["reason"], "harness_unavailable",
                "{answer}"
            );
        } else {
            assert_eq!(frame, FrameType::Response, "{harness}: {answer}");
            assert_eq!(answer["result"]["runner"]["harness"], *harness, "{answer}");
        }
    }
}
