use super::*;
use super::{requirements::live_transcribe_fixture, samples::Samples};

const DESKTOP: &str = "alfonso-desktop";
const DESKTOP_SELECTOR: &str = "operator_app:alfonso-desktop";
const SELECTORS: &[&str] = &["callosum", DESKTOP_SELECTOR];

async fn bind_desktop(h: &Arc<Harness>, app: &str) -> Route {
    let channel = h.reserve_channel();
    let epoch = 1;
    h.bind_frame(
        json!({
            "op": "route.bind",
            "route_channel": channel,
            "epoch": epoch,
            "target": {"kind": "management_surface", "module_id": crate::DEFAULT_MODULE_ID},
            "identity": {"harness": "desktop-voice-test", "session": "desktop-voice-test"},
            "principal": {"kind": "direct"},
            "operator_app": {"app": app, "pid": 1},
        }),
        channel,
        epoch,
    )
    .await
}

fn local_request() -> Value {
    json!({
        "consumer": "colliculus.voice_message",
        "kind": "transcribe",
        "privacy": "local_only",
        "requirements": {
            "duration_ms": 600000,
            "format": "audio/wav",
            "language": "en-US",
            "input_bytes": 19200000,
        },
        "caller_local": [{
            "kind": "transcribe",
            "provider": "apple",
            "model": "mac-transcriber",
            "local": true,
            "formats": ["audio/wav"],
            "languages": ["en-US"],
            "latency_class": "interactive",
            "max_input_bytes": 50000000,
            "max_duration_ms": 3600000,
        }],
    })
}

#[tokio::test]
async fn desktop_stamp_admits_voice_selection_without_changing_the_principal() {
    advertised_media(async {
        let h = setup_with_selectors(vec![], SELECTORS);
        let route = bind_desktop(&h, DESKTOP).await;
        let answer = select(&route, &local_request()).await;
        assert_eq!(answer["engine"]["provider"], "apple");
        assert_eq!(answer["engine"]["model"], "mac-transcriber");
        assert_eq!(answer["engine"]["caller_local"], true);
        let id = answer["decision_id"].as_str().unwrap();
        let decision = h.store().v1_decision(id).unwrap().unwrap();
        assert_eq!(decision.principal, "direct");
    })
    .await;
}

#[tokio::test]
async fn voice_selection_requires_the_listed_app_to_be_stamped_on_the_bind() {
    advertised_media(async {
        let h = setup_with_selectors(vec![], SELECTORS);
        let request = local_request();
        let unstamped = h.bind(json!({"kind": "direct"}), None).await;
        refuse(&unstamped, &request, "consumer_not_owned", None).await;

        let other_app = bind_desktop(&h, "other-app").await;
        refuse(&other_app, &request, "consumer_not_owned", None).await;

        let lookalike = h.bind(reserved(DESKTOP_SELECTOR), None).await;
        refuse(&lookalike, &request, "consumer_not_owned", None).await;

        let h = setup(vec![]);
        let unlisted = bind_desktop(&h, DESKTOP).await;
        refuse(&unlisted, &request, "consumer_not_owned", None).await;
    })
    .await;
}

#[test]
fn manifest_requests_the_operator_app_bind_stamp() {
    let manifest = crate::manifest(crate::DEFAULT_MODULE_ID);
    let provides = &manifest.capabilities.as_ref().unwrap().provides;
    assert!(provides.iter().any(|id| id == "operator-app/v1"));
}

fn remote_request(input_bytes: u64) -> Value {
    json!({
        "consumer": "colliculus.voice_message",
        "kind": "transcribe",
        "privacy": "remote_allowed",
        "requirements": {"input_bytes": input_bytes},
    })
}

#[tokio::test]
async fn serving_bytes_match_desktop_voice_vectors() {
    let _clock = crate::InjectedClock::set(samples::NOW as u64);
    let _ids = striatum_store::replay::Inputs::new(samples::NOW).install();
    let h = live_transcribe_fixture(SELECTORS);
    let desktop = bind_desktop(&h, DESKTOP).await;
    let unstamped = h.bind(json!({"kind": "direct"}), None).await;
    let local = local_request();
    let mut samples = Samples::default();
    let selected = samples
        .capture(
            "desktop-local-wins",
            &h,
            &desktop,
            &local,
            Some("mac-transcriber"),
        )
        .await;
    assert_eq!(
        selected["result"]["engine"],
        json!({"caller_local":true,"index":0,"local":true,"model":"mac-transcriber","provider":"apple"})
    );
    assert!(selected["result"].get("price").is_none());

    for (name, bytes, provider, model) in [
        (
            "desktop-remote-small",
            1_000_000,
            "google",
            "gemini-4-hydrogen",
        ),
        (
            "desktop-remote-large",
            19_200_000,
            "openai-platform",
            "gpt-transcribe",
        ),
    ] {
        let reply = samples
            .capture(name, &h, &desktop, &remote_request(bytes), Some(model))
            .await;
        assert_eq!(reply["result"]["engine"]["provider"], provider);
        assert_eq!(reply["result"]["engine"]["caller_local"], false);
    }
    samples
        .capture(
            "desktop-too-large",
            &h,
            &desktop,
            &remote_request(80_000_000),
            None,
        )
        .await;
    samples
        .capture_method(
            "desktop-unstamped",
            &h,
            &unstamped,
            "route.select",
            &local,
            Some(("consumer_not_owned", None)),
        )
        .await;
    samples.verify_set(
        "route-select-desktop-voice-v1",
        "UPDATE_DESKTOP_VOICE_VECTORS",
    );
}
