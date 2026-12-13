use super::{fixture, reserved, Harness, NOW};
use crate::fusiform_catalog::{
    apply_mapped_catalog,
    media_wave_tests::{chat_and_media_snapshot, GOLDEN},
    CONTEXT_OVERRIDE_GOLDEN,
};
use serde_json::{json, Value};
use subc_protocol::FrameType;

const RUNNER: &str = "fixture-chat-runner";
const LUNA: &str = "openai/gpt-5.6-luna";
const SOL: &str = "openai/gpt-6.1-sol";
const CHAT_ROUTES: [&str; 4] = [
    "anthropic/claude-opus-5-5",
    "google/gemini-4-hydrogen",
    SOL,
    LUNA,
];

async fn select_llm_routes(golden: &[u8], has_media_wave: bool) -> Vec<Value> {
    let _clock = crate::InjectedClock::set(NOW as u64);
    let _ids = striatum_store::replay::Inputs::new(NOW).install();
    let h = Harness::new("media-wave-llm");
    let consumers = [
        "athena",
        "lab",
        "core",
        "mason",
        "sidekick",
        fixture::SUMMARY,
    ];
    h.edit_config(|config| {
        config["runners"] = json!([{"module":RUNNER}]);
        for consumer in consumers {
            let owner = if consumer == fixture::SUMMARY {
                fixture::CONSUMER.trim_start_matches("reserved:")
            } else {
                "prefrontal-core"
            };
            config["consumers"][consumer] = json!({"owner":owner,"pay_per_token":true});
        }
    });
    // Keep the grades, vault listing and runner reachability identical; the
    // production writer overlays the decoded producer facts on those routes.
    let facts: Vec<_> = CHAT_ROUTES
        .iter()
        .map(|route| {
            let (provider, model) = route.split_once('/').unwrap();
            crate::tests::fact(provider, model)
        })
        .collect();
    h.install_facts(&facts);
    let snapshot = chat_and_media_snapshot(golden, has_media_wave);
    for route in CHAT_ROUTES {
        assert!(snapshot.model(route).unwrap().present, "{route}");
    }
    apply_mapped_catalog(h.store(), &snapshot, Some(&h.credentials()), None).unwrap();

    let core = h.bind(reserved("prefrontal-core"), None).await;
    let summary = h.bind(reserved(fixture::CONSUMER), None).await;
    let mut picks = Vec::new();
    for consumer in consumers {
        let route = if consumer == fixture::SUMMARY {
            &summary
        } else {
            &core
        };
        for pin in [None, Some(SOL), Some(LUNA)] {
            let mut params = json!({"consumer":consumer,"requirements":{"iq":40}});
            if let Some(pin) = pin {
                params["pin"] = json!(pin);
            }
            let (frame, reply) = route.call("route.select", &params).await;
            // Both captures mark Luna decommissioned. Listing the API-key and
            // ChatGPT login methods in the newer reply does not revive it.
            if pin == Some(LUNA) {
                assert_eq!(frame, FrameType::Error, "{consumer}: {reply}");
                assert_eq!(reply["code"], "pin_unavailable", "{consumer}: {reply}");
                assert_eq!(
                    reply["detail"],
                    json!({"pin":LUNA,"reason":"decommissioned"})
                );
                picks.push(json!({"consumer":consumer,"pin":pin,"refusal":reply["detail"]}));
                continue;
            }
            assert_eq!(
                frame,
                FrameType::Response,
                "{consumer} pin={pin:?}: {reply}"
            );
            let selected = &reply["result"]["route"];
            let key = format!(
                "{}/{}",
                selected["provider"].as_str().unwrap(),
                selected["model"].as_str().unwrap()
            );
            assert!(CHAT_ROUTES.contains(&key.as_str()), "{consumer}: {reply}");
            if let Some(pin) = pin {
                assert_eq!(key, pin, "{consumer}: {reply}");
            }
            picks.push(json!({"consumer":consumer,"pin":pin,"route":selected}));
        }
    }
    picks
}

#[tokio::test]
async fn media_wave_golden_swap_preserves_llm_picks() {
    let before = select_llm_routes(CONTEXT_OVERRIDE_GOLDEN, false).await;
    let after = select_llm_routes(GOLDEN, true).await;
    assert_eq!(before, after);
}
