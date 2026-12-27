//! The recorded wait for the readers in the other modules.

use sha2::{Digest, Sha256};

use super::*;

const FOLDER: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../test-vectors/route-saved-reset-wait-v1"
);

/// The raw request and reply bodies of one question that is told to wait.
async fn capture(stem: &str) -> (Vec<u8>, Vec<u8>) {
    let _clock = crate::InjectedClock::set(NOW);
    let _ids = striatum_store::replay::Inputs::new(NOW as i64).install();
    let rig = Rig::new(&[FIRST]).await;
    let params = match stem {
        "select" => {
            rig.use_up_all().await;
            rig.harness.edit_config(|config| {
                config["consumer_priorities"] = json!({fixture::SUMMARY:"worker"});
            });
            let frame = rig.owner.request_frame(
                "route.select",
                &json!({"consumer":fixture::SUMMARY,"requirements":{"iq":50}}),
            );
            let request = frame.body.clone();
            return (request, rig.harness.handle(frame).await.body);
        }
        "account-for" => {
            rig.use_up_all().await;
            rig.request("sample-turn")
        }
        "account-continue" => {
            let admitted = rig.ask_id("sample-run").await;
            given(&admitted, FIRST);
            rig.start("sample-run").await;
            rig.read(Reading::new(FIRST, NOW - 1_000, 100.0));
            json!({"mode":"continue","run_id":"sample-run","admission_id":"sample-run",
                "conversation_key":"sample-run","selection_id":"sample-selection",
                "previous_decision_id":admitted.1["result"]["reason"]["decision_id"],
                "exhausted":{"credential_id":credential(FIRST),"account":FIRST,
                    "limit_window":"seven_day","observed_at_ms":NOW,"resets_at_ms":RESET}})
        }
        other => panic!("unknown sample {other}"),
    };
    let frame = rig.runner.request_frame("route.account_for", &params);
    let request = frame.body.clone();
    let reply = rig.harness.handle(frame).await;
    (request, reply.body)
}

#[tokio::test]
async fn handler_samples_regenerate_byte_for_byte() {
    let folder = std::path::Path::new(FOLDER);
    let update = std::env::var_os("UPDATE_SAVED_RESET_WAIT_V1_SAMPLES").is_some();
    let mut files = Vec::new();
    for stem in ["account-continue", "account-for", "select"] {
        let (request, mut reply) = capture(stem).await;
        {
            let body: Value = serde_json::from_slice(&reply).unwrap();
            let detail = if stem == "account-continue" {
                &body["result"]["detail"]
            } else {
                &body["detail"]
            };
            let expected = json!([{"code":"reset_in_progress","group":"wait"}]);
            assert_eq!(detail["causes"], expected);
            let parsed: cortexkit_causes::Causes =
                serde_json::from_value(detail["causes"].clone()).unwrap();
            parsed.first().check().unwrap();
            crate::causes::registered_list()
                .allows(parsed.first())
                .unwrap();
            assert!(parsed.first().started.is_none());
            let raw = String::from_utf8(reply).unwrap();
            let extension = format!("\"causes\":{expected},");
            assert_eq!(raw.matches(&extension).count(), 1, "{raw}");
            let old = raw.replacen(&extension, "", 1);
            println!("sample saved-reset-{stem} before={old} after={raw}");
            reply = old.into_bytes();
        }
        files.push((format!("{stem}.reply.json"), reply));
        files.push((format!("{stem}.request.json"), request));
    }
    if update {
        for (name, bytes) in &files {
            std::fs::write(folder.join(name), bytes).unwrap();
        }
        let mut names: Vec<_> = files.iter().map(|(name, _)| name.clone()).collect();
        names.push("README.md".into());
        names.sort();
        let sums: String = names
            .iter()
            .map(|name| {
                let bytes = std::fs::read(folder.join(name)).unwrap();
                format!("{:x}  {name}\n", Sha256::digest(bytes))
            })
            .collect();
        std::fs::write(folder.join("SHA256SUMS"), sums).unwrap();
    }
    for (name, bytes) in &files {
        assert_eq!(
            String::from_utf8_lossy(&std::fs::read(folder.join(name)).unwrap()),
            String::from_utf8_lossy(bytes),
            "{name}"
        );
    }
    for line in std::fs::read_to_string(folder.join("SHA256SUMS"))
        .unwrap()
        .lines()
    {
        let (sum, name) = line.split_once("  ").unwrap();
        let bytes = std::fs::read(folder.join(name)).unwrap();
        assert_eq!(format!("{:x}", Sha256::digest(bytes)), sum, "{name}");
    }
}

/// The readers' own contract crate accepts both forms, and a reader that
/// doesn't know `waiting_for` waits all the same.
#[tokio::test]
async fn the_contract_reads_the_samples_as_waits() {
    use cortexkit_role_routing::refusals::{retry_class, RetryClass};

    let read = |name: &str| -> Value {
        serde_json::from_slice(&std::fs::read(std::path::Path::new(FOLDER).join(name)).unwrap())
            .unwrap()
    };
    for stem in ["account-for", "select"] {
        let mut refusal = read(&format!("{stem}.reply.json"));
        for _ in 0..2 {
            assert!(matches!(
                retry_class(refusal["code"].as_str().unwrap(), &refusal["detail"]),
                RetryClass::RetryAt(at) if at == NOW + 5_000
            ));
            refusal["detail"]
                .as_object_mut()
                .unwrap()
                .remove("waiting_for");
        }
    }
    let hold = read("account-continue.reply.json")["result"].clone();
    let parsed: cortexkit_role_routing::account_continue::ContinueAnswer =
        serde_json::from_value(hold.clone()).unwrap();
    assert_eq!(serde_json::to_value(parsed).unwrap(), hold);
}
