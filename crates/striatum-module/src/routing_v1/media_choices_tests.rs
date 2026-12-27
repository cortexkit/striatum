use std::{collections::BTreeMap, path::Path, sync::Arc};

use cortexkit_claustrum_client::{ListedCredential, ListedGrant, ScopedCredentialListing};
use cortexkit_role_routing::{
    media_choices::{check_media_choices, MediaChoicesAnswer, MediaChoicesRequest},
    ops::ROUTE_MEDIA_CHOICES,
};
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};
use striatum_core::RouteStateStore;
use subc_protocol::FrameType;

use super::conformance_tests::{reserved, Harness, Route};
use crate::{
    broca_credentials::BrocaCredentials,
    fusiform_catalog::{
        apply_mapped_catalog,
        media_batch2_tests::{Capture, AFTER},
        media_wave_tests::{FLUX, KLING, MINIMAX},
    },
};

const NOW: u64 = 1_800_000_000_000;
const NOVA: &str = "deepgram/nova-3";
const LOCAL: &str = "on-device/fixture-image";
const KINDS: [(&str, &str, &str); 4] = [
    ("image", "image", "image/png"),
    ("video", "video", "video/mp4"),
    ("speech", "synthesize", "audio/mpeg"),
    ("transcription", "transcribe", "application/json"),
];
const RECORDED: [(&str, &str, &str); 4] = [
    (
        "image",
        FLUX,
        include_str!("../../fixtures/fusiform-media-wave1/fal-flux-3-text-to-image.json"),
    ),
    (
        "video",
        KLING,
        include_str!(
            "../../fixtures/fusiform-media-wave1/fal-kling-video-v3-pro-text-to-video.json"
        ),
    ),
    (
        "speech",
        MINIMAX,
        include_str!("../../fixtures/fusiform-media-wave1/fal-minimax-speech-02-hd.json"),
    ),
    (
        "transcription",
        NOVA,
        include_str!("../../fixtures/fusiform-media-batch2/deepgram--nova-3.json"),
    ),
];

fn consumer(kind: &str) -> String {
    format!("colliculus.agent.{kind}")
}

fn declarations(engines: Vec<Value>) -> Value {
    json!([
        {"module_id":"colliculus","nonce_verified":true,
            "role_declarations":{"routing/v1":{"consumers":KINDS.map(|(kind, _, _)|
                json!({"name":consumer(kind),"kind":kind}))}}},
        {"module_id":"fixture-media","nonce_verified":true,
            "role_declarations":{"media-provider/v1":{"engines":engines}}}
    ])
}

fn engine(key: &str, kind: &str, mime: &str, local: bool) -> Value {
    let (provider, model) = key.split_once('/').unwrap();
    json!({"kind":kind,"provider":provider,"model":model,"local":local,
        "formats":[mime],"latency_class":"interactive"})
}

fn apply_keys(h: &Harness, providers: &[&str]) {
    let listing = ScopedCredentialListing {
        view: format!("media-choices-fixture-{}", providers.len()),
        credentials: providers
            .iter()
            .map(|provider| ListedCredential {
                id: format!("fixture-key-{provider}"),
                categories: vec!["media-provider".into()],
                credential_type: "apikey".into(),
                auth_method: Some("apikey".into()),
                state: "active".into(),
                provider_ids: vec![(*provider).into()],
                ..Default::default()
            })
            .collect(),
        grant_tuples: vec![ListedGrant {
            selector_kind: "category".into(),
            selector: "media-provider".into(),
            operation: "list".into(),
        }],
        ..Default::default()
    };
    h.credentials().lock().unwrap().apply_listing(&listing, NOW);
}

fn fixture() -> (Arc<Harness>, Value) {
    let h = Harness::new("media-choices");
    h.set_credentials(BrocaCredentials::default());
    apply_keys(&h, &["fal", "deepgram"]);
    let capture = Capture::read(AFTER);
    let mut engines = Vec::new();
    for reply in capture.media_replies() {
        let value: Value = serde_json::from_slice(reply).unwrap();
        for (key, row) in value["models"].as_object().unwrap() {
            let (_, kind, mime) = KINDS
                .iter()
                .find(|(kind, _, _)| row["model.type"] == *kind)
                .unwrap();
            engines.push(engine(key, kind, mime, false));
        }
    }
    let modules = declarations(engines);
    super::consumers::replace_catalog(&modules);
    apply_mapped_catalog(
        h.store(),
        &capture.media_snapshot(),
        Some(&h.credentials()),
        None,
    )
    .unwrap();
    (h, modules)
}

async fn result(route: &Route, method: &str, params: &Value) -> Value {
    let (frame, value) = route.call(method, params).await;
    assert_eq!(frame, FrameType::Response, "{method}: {value}");
    value["result"].clone()
}

async fn choices(route: &Route, consumer: &str, kind: &str) -> Value {
    result(
        route,
        ROUTE_MEDIA_CHOICES,
        &json!({"consumer":consumer,"kind":kind}),
    )
    .await
}

fn object_bytes(row: &Value, prefixes: &[&str]) -> Vec<u8> {
    let expected: Map<String, Value> = row
        .as_object()
        .unwrap()
        .iter()
        .filter(|(key, _)| prefixes.iter().any(|prefix| key.starts_with(prefix)))
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect();
    serde_json::to_vec(&expected).unwrap()
}

#[tokio::test]
async fn media_snapshot_fence_is_exact_for_choices_and_pins() {
    const BASE: &str = "fixture-provider/team/small";
    const EFFORT_CAPACITY: &str = "fixture-provider/team";
    let _clock = crate::InjectedClock::set(NOW);

    // Older reports could name just the provider as capacity. The declared
    // engine still identifies the model even without a chat catalog row.
    for (capacities, open) in [
        (&[BASE][..], false),
        (&[EFFORT_CAPACITY][..], true),
        (&["fixture-provider"][..], false),
        (&[EFFORT_CAPACITY, BASE][..], false),
    ] {
        let h = Harness::new("media-snapshot-fence");
        h.set_credentials(BrocaCredentials::default());
        apply_keys(&h, &["fixture-provider"]);
        super::consumers::replace_catalog(&declarations(vec![engine(
            BASE,
            "image",
            "image/png",
            false,
        )]));
        let route = h.bind(reserved("colliculus"), None).await;
        let consumer = consumer("image");
        let pin = json!({"consumer":consumer,"kind":"image","pin":BASE,
            "requirements":{},"privacy":"remote_allowed"});
        let answer = choices(&route, &consumer, "image").await;
        assert_eq!(answer["engines"].as_array().unwrap().len(), 1, "{answer}");
        let (frame, baseline) = route.call("route.select", &pin).await;
        assert_eq!(frame, FrameType::Response, "{baseline}");

        let until = (NOW + 10_000) as f64;
        for capacity in capacities {
            h.store()
                .update_route_state(
                    BASE,
                    capacity,
                    &striatum_core::RouteStateUpdate {
                        cooldown_until: Some(until),
                        observed_at_ms: Some(NOW as i64),
                        ..Default::default()
                    },
                )
                .unwrap();
        }
        if capacities == [EFFORT_CAPACITY, BASE] {
            // The media API exposes only the literal model. Inspect the effort
            // wall too so a write replacing it cannot pass the endpoint checks.
            let snapshot = h.store().build_snapshot(NOW as f64).unwrap();
            for id in [
                striatum_core::RouteId::from_parts("fixture-provider", "team", Some("small")),
                striatum_core::RouteId::from_parts("fixture-provider", "team/small", None),
            ] {
                assert_eq!(
                    snapshot.by_route[&id.to_owned_id()].cooldown_until,
                    Some(until)
                );
            }
        }
        let answer = choices(&route, &consumer, "image").await;
        let (frame, pin_answer) = route.call("route.select", &pin).await;
        assert_eq!(
            (answer["engines"].as_array().unwrap().len(), frame),
            (
                usize::from(open),
                if open {
                    FrameType::Response
                } else {
                    FrameType::Error
                }
            ),
            "{capacities:?}: choices {answer}, pin {pin_answer}"
        );
    }
}

#[tokio::test]
async fn media_choices_lists_only_usable_engines_with_verbatim_catalog_objects() {
    let _clock = crate::InjectedClock::set(NOW);
    let (h, _) = fixture();
    let route = h.bind(reserved("colliculus"), None).await;
    let discovery = result(&route, "role.describe", &json!({})).await;
    assert!(discovery["capabilities"]
        .as_array()
        .unwrap()
        .contains(&json!("media_choices")));
    assert!(discovery["ops"]
        .as_array()
        .unwrap()
        .contains(&json!(ROUTE_MEDIA_CHOICES)));
    for (kind, key, recording) in RECORDED {
        let (provider, model) = key.split_once('/').unwrap();
        let row: Value = serde_json::from_str(recording).unwrap();
        let row = &row["models"][key];
        let consumer = consumer(kind);
        let answer = choices(&route, &consumer, kind).await;
        let decoded: MediaChoicesAnswer = serde_json::from_value(answer.clone()).unwrap();
        check_media_choices(&MediaChoicesRequest::new(consumer, kind), &decoded).unwrap();
        assert_eq!(decoded.catalog_version, "0");
        assert_eq!(answer["engines"].as_array().unwrap().len(), 1, "{answer}");
        let choice = &answer["engines"][0];
        assert_eq!(
            (choice["provider"].as_str(), choice["model"].as_str()),
            (Some(provider), Some(model))
        );
        assert_eq!(
            serde_json::to_vec(&choice["prices"]).unwrap(),
            object_bytes(row, &["rate."]),
            "prices for {key}"
        );
        assert_eq!(
            serde_json::to_vec(&choice["facts"]).unwrap(),
            object_bytes(row, &["limit.", "capability."]),
            "facts for {key}"
        );
        assert_eq!(choice["name"], row["model.name"]);
        assert_eq!(choice["billing"], "per_use");
        assert_eq!(choice["local"], false);
    }
}

#[tokio::test]
async fn media_choices_admits_owner_and_keeps_unknown_or_unpinnable_kinds_empty() {
    let _clock = crate::InjectedClock::set(NOW);
    let h = Harness::new("media-choices-admission");
    // Even a declared music engine cannot be offered until select can pin it.
    let mut modules = declarations(vec![engine(
        "on-device/fixture-song",
        "music",
        "audio/wav",
        true,
    )]);
    modules[0]["role_declarations"]["routing/v1"]["consumers"]
        .as_array_mut()
        .unwrap()
        .push(json!({"name":consumer("music"),"kind":"music"}));
    super::consumers::replace_catalog(&modules);
    assert_eq!(
        super::consumers::engine_declarations()["fixture-media"].engines[0]
            .kind
            .as_str(),
        "music"
    );
    let owner = h.bind(reserved("colliculus"), None).await;
    for (consumer, kind) in [
        (consumer("music"), "music"),
        (consumer("image"), "future-kind"),
    ] {
        let answer = choices(&owner, &consumer, kind).await;
        assert_eq!(answer["engines"], json!([]));
        assert_eq!(answer["consumer"], consumer);
        assert_eq!(answer["kind"], kind);
    }
    let foreign = h.bind(reserved("stranger"), None).await;
    for (route, consumer, code) in [
        (&owner, "not.declared".to_owned(), "unknown_consumer"),
        (&foreign, consumer("image"), "consumer_not_owned"),
    ] {
        // Admission also applies when the kind is unknown.
        let (frame, refusal) = route
            .call(
                ROUTE_MEDIA_CHOICES,
                &json!({"consumer":consumer,"kind":"future-kind"}),
            )
            .await;
        assert_eq!(frame, FrameType::Error, "{refusal}");
        assert_eq!(refusal["code"], code);
        assert_eq!(refusal["detail"]["consumer"], consumer);
    }
    let (frame, refusal) = owner
        .call(
            ROUTE_MEDIA_CHOICES,
            &json!({"consumer":consumer("image"),"kind":"image","unexpected":true}),
        )
        .await;
    assert_eq!(frame, FrameType::Error, "{refusal}");
    assert_eq!(refusal["code"], "invalid_request");
    assert_eq!(refusal["detail"]["field"], "unexpected");
}

#[tokio::test]
async fn media_choices_pins_round_trip_and_a_lost_key_does_not_substitute() {
    let _clock = crate::InjectedClock::set(NOW);
    let (h, mut modules) = fixture();
    let local = engine(LOCAL, "image", "image/png", true);
    modules[1]["role_declarations"]["media-provider/v1"]["engines"]
        .as_array_mut()
        .unwrap()
        .insert(0, local.clone());
    modules
        .as_array_mut()
        .unwrap()
        .push(json!({"module_id":"second-media","nonce_verified":true,
        "role_declarations":{"media-provider/v1":{"engines":[local]}}}));
    super::consumers::replace_catalog(&modules);
    h.edit_config(|config| config["models"][FLUX] = json!({"pin_only":true}));
    let route = h.bind(reserved("colliculus"), None).await;
    for (kind, wire_kind, _) in KINDS {
        let consumer = consumer(kind);
        let answer = choices(&route, &consumer, kind).await;
        let engines = answer["engines"].as_array().unwrap();
        assert_eq!(
            engines.len(),
            if kind == "image" { 2 } else { 1 },
            "{answer}"
        );
        if kind == "image" {
            assert_eq!(engines[0]["provider"], "fal");
            assert_eq!(
                engines[1],
                json!({"provider":"on-device","model":"fixture-image",
                "local":true,"billing":"free","prices":{},"facts":{}})
            );
        }
        for choice in engines {
            let pin = format!(
                "{}/{}",
                choice["provider"].as_str().unwrap(),
                choice["model"].as_str().unwrap()
            );
            let selected = result(
                &route,
                "route.select",
                &json!({"consumer":consumer,"kind":wire_kind,
                "pin":pin,"requirements":{},"privacy":"remote_allowed"}),
            )
            .await;
            for field in ["provider", "model", "local"] {
                assert_eq!(
                    selected["engine"][field], choice[field],
                    "{pin}: {selected}"
                );
            }
        }
    }
    let consumer = consumer("image");
    apply_keys(&h, &["deepgram"]);
    let answer = choices(&route, &consumer, "image").await;
    assert_eq!(answer["engines"].as_array().unwrap().len(), 1);
    assert_eq!(answer["engines"][0]["provider"], "on-device");
    let (frame, refusal) = route
        .call(
            "route.select",
            &json!({"consumer":consumer,"kind":"image",
        "pin":FLUX,"requirements":{},"privacy":"remote_allowed"}),
        )
        .await;
    assert_eq!(frame, FrameType::Error, "{refusal}");
    assert_eq!(refusal["code"], "pin_unavailable");
    assert_eq!(refusal["detail"]["reason"], "not_available");
}

#[tokio::test]
async fn media_choices_omits_unregistered_excluded_and_retired_engines() {
    let _clock = crate::InjectedClock::set(NOW);
    let (h, mut modules) = fixture();
    let owner = h.bind(reserved("colliculus"), None).await;
    let image = consumer("image");
    h.edit_config(|config| config["models"][FLUX] = json!({"not_for":[image]}));
    assert_eq!(choices(&owner, &image, "image").await["engines"], json!([]));

    // Keep a key and the priced catalog row, but remove the running declaration.
    let node = &mut modules[1]["role_declarations"]["media-provider/v1"]["engines"];
    let (provider, model) = MINIMAX.split_once('/').unwrap();
    node.as_array_mut()
        .unwrap()
        .retain(|engine| engine["provider"] != provider || engine["model"] != model);
    modules.as_array_mut().unwrap().push(json!({"module_id":"unverified-media","nonce_verified":false,
        "role_declarations":{"media-provider/v1":{"engines":[engine(MINIMAX,"synthesize","audio/mpeg",false)]}}}));
    super::consumers::replace_catalog(&modules);
    assert_eq!(
        choices(&owner, &consumer("speech"), "speech").await["engines"],
        json!([])
    );

    let snapshot = crate::fusiform_catalog::decode_catalog_get(&serde_json::to_vec(&json!({
        "catalog_version":1,"resolved_at_ms":NOW,"models":{
            (KLING):{"existence":"absent","model.type":"video"},
            (NOVA):{"existence":"present","model.type":"transcription","quality.decommissioned":true}
        }
    })).unwrap()).unwrap();
    apply_mapped_catalog(h.store(), &snapshot, Some(&h.credentials()), None).unwrap();
    for kind in ["video", "transcription"] {
        assert_eq!(
            choices(&owner, &consumer(kind), kind).await["engines"],
            json!([])
        );
    }
}

#[tokio::test]
async fn media_choices_vectors_match_served_frames() {
    let _clock = crate::InjectedClock::set(NOW);
    let (h, _) = fixture();
    let route = h.bind(reserved("colliculus"), None).await;
    let dir =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/route-media-choices-v1");
    let update = std::env::var_os("UPDATE_ROUTE_MEDIA_CHOICES_VECTORS").is_some();
    let mut samples = BTreeMap::new();
    for (consumer_kind, kind) in [
        ("image", "image"),
        ("video", "video"),
        ("speech", "speech"),
        ("transcription", "transcription"),
        ("image", "future-kind"),
    ] {
        let frame = route.request_frame(
            ROUTE_MEDIA_CHOICES,
            &json!({"consumer":consumer(consumer_kind),"kind":kind}),
        );
        let request = frame.body.clone();
        let reply = h.handle(frame).await;
        assert_eq!(
            reply.header.ty,
            FrameType::Response,
            "{}",
            String::from_utf8_lossy(&reply.body)
        );
        let mut sample = b"{\"request\":".to_vec();
        sample.extend_from_slice(&request);
        sample.extend_from_slice(b",\"reply\":");
        sample.extend_from_slice(&reply.body);
        sample.push(b'}');
        samples.insert(format!("{kind}.json"), sample);
    }
    let mut sums = String::new();
    for (name, sample) in samples {
        use std::fmt::Write as _;
        writeln!(sums, "{:x}  {name}", Sha256::digest(&sample)).unwrap();
        if update {
            std::fs::write(dir.join(&name), &sample).unwrap();
        }
        assert_eq!(std::fs::read(dir.join(&name)).unwrap(), sample, "{name}");
    }
    if update {
        std::fs::write(dir.join("SHA256SUMS"), &sums).unwrap();
    }
    assert_eq!(
        std::fs::read_to_string(dir.join("SHA256SUMS")).unwrap(),
        sums
    );
}
