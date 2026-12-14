use std::collections::BTreeMap;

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
const HELLO: &[u8] = include_bytes!(
    "../../../../fixtures/thalamus-antigravity-surfaces-v1/routing-hello-runner.json"
);
const DESCRIBE: &[u8] = include_bytes!(
    "../../../../fixtures/thalamus-antigravity-surfaces-v1/role-describe-opencode2.json"
);
const PREVIOUS_HELLO: &[u8] =
    include_bytes!("../../../../fixtures/thalamus-routing-runner-serves-v1/all-harnesses.json");
const PREVIOUS_DESCRIBE: &[u8] =
    include_bytes!("../../../../fixtures/thalamus-routing-runner-serves-v1/describe-serves.json");

fn catalog_row(module: &str, slot: Value) -> Value {
    json!({
        "module_id":module, "state":"running", "nonce_verified":true,
        "incarnation":format!("{module}-incarnation"), "spawn":1,
        "role_declarations":{"routing/v1":slot}
    })
}

fn thalamus_catalog_row(bytes: &[u8]) -> Value {
    let runner: Value = serde_json::from_slice(bytes).unwrap();
    catalog_row(MODULE, json!({"runner":runner}))
}

#[test]
fn thalamus_hello_auto_enrolls_antigravity_with_only_plans() {
    assert_eq!(
        format!("{:x}", Sha256::digest(HELLO)),
        "75a41ab4333d9e656864cbfec69965fc5cc4f6c14534122712eb97294ab324f3"
    );
    let mut credentials = BrocaCredentials::default();
    let mut cache = DescribeCache::default();
    cache.catalog(
        &json!([thalamus_catalog_row(PREVIOUS_HELLO)]),
        &[],
        &mut credentials,
        NOW as i64,
    );
    let previous = credentials.runner_declarations[MODULE].clone();
    let connected = cache.catalog(
        &json!([thalamus_catalog_row(HELLO)]),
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
    for existing in previous.harnesses.as_deref().unwrap() {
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
        json!(["plans"])
    );
}

#[tokio::test]
async fn pinned_mason_skips_antigravity_because_it_lacks_submit_tool() {
    const MODEL: &str = "antigravity-gemini-4-neon";
    const ROUTE: &str = "google/antigravity-gemini-4-neon";
    const PIN: &str = "google/antigravity-gemini-4-neon:high";
    const BROCA_HELLO: &[u8] =
        include_bytes!("../../../../fixtures/broca-one-harness-1203/hello-routing-slot.json");
    const BROCA_DESCRIBE: &[u8] =
        include_bytes!("../../../../fixtures/broca-one-harness-1203/role-describe-serves.json");

    let _clock = crate::InjectedClock::set(NOW);
    let rig = Harness::new("antigravity-mason-pin");
    rig.install_facts(&[crate::tests::fact("google", MODEL)]);
    seed_for_test(
        rig.store_path(),
        ROUTE,
        test_graded("low", &["low", "high"]),
    );
    rig.edit_config(|config| {
        config["runners"] = json!([
            {"module":MODULE,"via_vault":true}, {"module":"broca","via_vault":true}
        ]);
        config["consumers"]["prefrontal.mason"] = json!({
            "owner":"prefrontal", "mode":"demand", "runners":[
                {"module":MODULE, "harness":HARNESS, "routes":[PIN]},
                {"module":"broca"}
            ]
        });
    });

    let mut cache = DescribeCache::default();
    let shared = rig.credentials();
    let mut broca: Value = serde_json::from_slice(BROCA_DESCRIBE).unwrap();
    {
        let mut credentials = shared.lock().unwrap();
        cache.catalog(
            &json!([
                thalamus_catalog_row(HELLO),
                catalog_row("broca", serde_json::from_slice(BROCA_HELLO).unwrap())
            ]),
            &rig.operator_config().v1_runners(),
            &mut credentials,
            NOW as i64,
        );
        let thalamus = json!({"capabilities":["serves"],"serves":{
            "generation":"enabled-antigravity",
            "harnesses":{HARNESS:[{"provider":"google","models":[MODEL]}]}
        }});
        assert!(cache.reply(MODULE, Some(&thalamus), &mut credentials, NOW as i64));
        assert!(cache.reply("broca", Some(&broca), &mut credentials, NOW as i64));
    }

    let owner = rig.bind(reserved("prefrontal"), None).await;
    let mut request = json!({
        "consumer":"prefrontal.mason", "pin":PIN,
        "requirements":{"iq":30,"harness_capabilities":["submit_tool","plans"]}
    });
    let (ty, answer) = owner.call("route.select", &request).await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    assert_eq!(answer["result"]["runner"]["module"], "broca", "{answer}");
    assert_eq!(answer["result"]["runner"]["harness"], "broca", "{answer}");
    assert_eq!(
        answer["result"]["route"],
        json!({"provider":"google","model":MODEL,"variant":"high"})
    );
    assert_eq!(answer["result"]["pin_outcome"], "pinned", "{answer}");
    println!(
        "Mason pin with Broca serving the model: {}",
        answer["result"]["runner"]
    );

    broca["serves"] = json!({"generation":"broca-without-the-model","harnesses":{"broca":[]}});
    assert!(cache.reply(
        "broca",
        Some(&broca),
        &mut shared.lock().unwrap(),
        NOW as i64
    ));
    let (ty, refusal) = owner.call("route.select", &request).await;
    assert_eq!(ty, FrameType::Error, "{refusal}");
    assert_eq!(refusal["code"], "pin_unavailable", "{refusal}");
    assert_eq!(refusal["detail"]["reason"], "not_available", "{refusal}");
    assert_eq!(refusal["detail"]["pin"], PIN, "{refusal}");
    assert_eq!(
        refusal["detail"]["runners"][0]["module"], "broca",
        "{refusal}"
    );
    assert_eq!(
        refusal["detail"]["runners"][0]["unavailable_harnesses"][0]["reason"], "model_not_served",
        "{refusal}"
    );
    println!("Mason pin without a serving fallback: {refusal}");

    // Narrow to Thalamus to get its capability refusal rather than Broca's model refusal.
    request["runners"] = json!([MODULE]);
    let (ty, refusal) = owner.call("route.select", &request).await;
    assert_eq!(ty, FrameType::Error, "{refusal}");
    assert_eq!(refusal["code"], "no_route", "{refusal}");
    assert_eq!(
        refusal["detail"]["reason"], "harness_unavailable",
        "{refusal}"
    );
    assert_eq!(
        refusal["detail"]["runners"][0],
        json!({
            "module":MODULE,"harness":HARNESS,"reason":"capabilities_missing",
            "missing":{"thalamus-harness/antigravity":["submit_tool"]}
        }),
        "{refusal}"
    );
    println!("Mason pin restricted to Thalamus: {refusal}");

    // Pin syntax uses a colon, but the settings matcher uses slash-delimited route keys.
    request["requirements"]["harness_capabilities"] = json!(["plans"]);
    let (ty, refusal) = owner.call("route.select", &request).await;
    assert_eq!(ty, FrameType::Error, "{refusal}");
    println!("Plans-only pin with literal :high in settings: {refusal}");

    rig.edit_config(|config| {
        config["consumers"]["prefrontal.mason"]["runners"][0]["routes"] = json!([ROUTE]);
    });
    request["requirements"]["harness_capabilities"] = json!(["submit_tool", "plans"]);
    let (ty, refusal) = owner.call("route.select", &request).await;
    assert_eq!(ty, FrameType::Error, "{refusal}");
    assert_eq!(
        refusal["detail"]["runners"][0]["missing"]["thalamus-harness/antigravity"],
        json!(["submit_tool"]),
        "{refusal}"
    );

    // With a matching route key, removing only the missing need admits Antigravity.
    request["requirements"]["harness_capabilities"] = json!(["plans"]);
    let (ty, answer) = owner.call("route.select", &request).await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    assert_eq!(answer["result"]["runner"]["module"], MODULE, "{answer}");
    assert_eq!(answer["result"]["runner"]["harness"], HARNESS, "{answer}");
    assert_eq!(
        answer["result"]["route"],
        json!({"provider":"google","model":MODEL,"variant":"high"})
    );
}

#[tokio::test]
async fn thalamus_signed_out_sample_is_stored_as_advisory_even_when_bound() {
    // Thalamus captured these params while reporting a suspended login. The
    // route helper wraps them in the original method and params body without
    // adding a caller member.
    const PARAMS: &[u8] = br#"{"admission_id":"demo-admission","event_id":"demo-admission:7:signed_out","kind":"signed_out"}"#;
    let _clock = crate::InjectedClock::set(NOW);
    let (rig, _) = crate::routing_v1::account_classes_tests::setup("synthetic", false);
    rig.edit_config(|config| {
        config["runners"] = json!([{"module":MODULE,"via_vault":true}]);
    });
    let route = rig.bind(reserved(MODULE), None).await;
    let (ty, answer) = route
        .call(
            "route.account_for",
            &json!({
                "provider":"synthetic", "model":"model", "conversation_key":"demo-conversation",
                "admission_id":"demo-admission"
            }),
        )
        .await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    let admission = || {
        rig.store()
            .account_read(|tx| tx.admission("reserved:thalamus-harness", "demo-admission"))
            .unwrap()
            .unwrap()
    };
    let before = admission();

    let (ty, body) = route.call_raw_params("route.account_observe", PARAMS).await;
    let reply: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(ty, FrameType::Response, "{reply}");
    let observation = &reply["result"]["observation"];
    let id = observation["id"].as_str().unwrap();
    assert_eq!(
        observation,
        &json!({"id":id,"duplicate":false,"bound":true,"effects":[]})
    );
    println!("Signed-out sample: {reply}");

    let connection = rusqlite::Connection::open(rig.store_path()).unwrap();
    let (kind, effects): (String, String) = connection
        .query_row(
            "SELECT kind, effects_json FROM account_observation
         WHERE observation_id=?1 AND event_id='demo-admission:7:signed_out'",
            [id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(kind, "signed_out");
    assert_eq!(
        serde_json::from_str::<Value>(&effects).unwrap(),
        json!([
            {"effect":"advisory", "why":"unknown observation kind"}
        ])
    );
    assert_eq!(admission(), before);
    assert!(rig
        .store()
        .credential_entitlement_fences()
        .unwrap()
        .is_empty());
    assert!(crate::account_state::snapshot(rig.store())
        .unwrap()
        .admissions
        .signed_out_credentials("reserved:thalamus-harness", "demo-admission", "demo-run")
        .unwrap()
        .is_empty());
}

#[test]
fn thalamus_describe_with_antigravity_off_keeps_the_existing_harnesses() {
    assert_eq!(
        format!("{:x}", Sha256::digest(DESCRIBE)),
        "0044e552b46eabc9c85b7768df66fe8fd24846777242632580fcf8e656059f98"
    );
    let mut cache = DescribeCache::default();
    let mut credentials = BrocaCredentials::default();
    for (hello, describe, beam) in [
        (PREVIOUS_HELLO, PREVIOUS_DESCRIBE, "beam-free"),
        (HELLO, DESCRIBE, "beam-contributor"),
    ] {
        cache.catalog(
            &json!([thalamus_catalog_row(hello)]),
            &[],
            &mut credentials,
            NOW as i64,
        );
        let reply = serde_json::from_slice(describe).unwrap();
        assert!(cache.reply(MODULE, Some(&reply), &mut credentials, NOW as i64));
        let lists: BTreeMap<_, _> = credentials.runner_serves[MODULE]
            .lists(NOW as i64)
            .collect();
        assert_eq!(
            lists.keys().copied().collect::<Vec<_>>(),
            [Some("claude-code"), Some("opencode2"), Some("pi")]
        );
        assert!(lists[&Some("claude-code")].is_empty());
        assert!(lists[&Some("pi")].is_empty());
        let [go] = lists[&Some("opencode2")] else {
            panic!("expected one OpenCode 2 provider");
        };
        assert_eq!(go.provider, "opencode-go");
        assert!(!go.all);
        assert!(!go.keyless);
        // The catalog was refreshed between recordings; both lists still serve only OpenCode 2.
        for model in ["probe", "wide", beam] {
            assert_eq!(go.placement(model), Some(false), "{model}");
        }
        assert_eq!(go.placement("unsupported"), None);
    }
}
