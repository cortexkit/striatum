use super::*;
use crate::fusiform_catalog::{
    apply_mapped_catalog,
    media_batch2_tests::{Capture, AFTER, BEFORE},
    media_wave_tests::{recorded_media_snapshot, FLUX, KLING, MINIMAX, WAN},
};

const MEDIA: [(&str, &str, &str); 4] = [
    ("image", FLUX, "image/png"),
    ("video", KLING, "video/mp4"),
    ("synthesize", MINIMAX, "audio/mpeg"),
    ("video", WAN, "video/mp4"),
];

fn declare(engines: &[(&str, &str, &str)]) {
    let engines: Vec<_> = engines
        .iter()
        .map(|(kind, route, format)| {
            let (provider, model) = route.split_once('/').unwrap();
            json!({"kind":kind,"provider":provider,"model":model,"local":false,
                "formats":[format],"latency_class":"interactive"})
        })
        .collect();
    super::super::super::consumers::replace_catalog(&json!([
        {"module_id":"colliculus","nonce_verified":true,"role_declarations":{
            "media-provider/v1":{"engines":engines},
            "routing/v1":{"consumers":[
                {"name":"colliculus.image","kind":"image"},
                {"name":"colliculus.video","kind":"video"},
                {"name":"colliculus.synthesize","kind":"synthesize"}
            ]}
        }}
    ]));
}

async fn pick(route: &Route, request: &Value) -> String {
    let answer = select(route, request).await;
    let engine = &answer["engine"];
    format!(
        "{}/{}",
        engine["provider"].as_str().unwrap(),
        engine["model"].as_str().unwrap()
    )
}

#[tokio::test]
async fn media_wave_catalog_does_not_declare_engines_or_set_pin_policy() {
    advertised_media(async {
        let h = Harness::new("media-wave");
        let keys = ["media-vendor", "fal", "replicate"]
            .into_iter()
            .map(|provider| {
                let mut row = key(&format!("fixture-{provider}"));
                row.provider_ids = vec![provider.into()];
                row
            })
            .collect();
        h.set_credentials(media_credentials(keys));
        let baseline = [
            ("image", "media-vendor/image", "image/png"),
            ("video", "media-vendor/video", "video/mp4"),
            ("synthesize", "media-vendor/synthesize", "audio/mpeg"),
        ];
        let image = json!({"consumer":"colliculus.image","kind":"image",
            "requirements":{},"privacy":"remote_allowed"});
        let route = h.bind(reserved("colliculus"), None).await;
        declare(&baseline);
        let before = pick(&route, &image).await;
        assert_eq!(before, "media-vendor/image");

        let snapshot = recorded_media_snapshot();
        apply_mapped_catalog(h.store(), &snapshot, Some(&h.credentials()), None).unwrap();
        assert_eq!(pick(&route, &image).await, before);
        for (kind, manual, format) in MEDIA {
            let mut params = image.clone();
            params["consumer"] = json!(format!("colliculus.{kind}"));
            params["kind"] = json!(kind);
            params["pin"] = json!(manual);
            declare(&baseline);
            refuse(&route, &params, "pin_unavailable", None).await;

            // Catalog rows only supply facts. Registration and a usable key
            // make a remote engine eligible even without a request pin.
            declare(&[(kind, manual, format)]);
            assert_eq!(pick(&route, &params).await, manual);
            params.as_object_mut().unwrap().remove("pin");
            assert_eq!(pick(&route, &params).await, manual);

            h.edit_config(|config| config["models"][manual] = json!({"pin_only":true}));
            let mut engines = baseline.to_vec();
            engines.push((kind, manual, format));
            declare(&engines);
            assert_eq!(pick(&route, &params).await, format!("media-vendor/{kind}"));
            params["pin"] = json!(manual);
            assert_eq!(pick(&route, &params).await, manual);
        }
    })
    .await;
}

#[tokio::test]
async fn media_batch2_golden_swap_keeps_automatic_and_pinned_picks() {
    advertised_media(async {
        let mut observations = Vec::new();
        for (golden, endpoint) in [(BEFORE, false), (AFTER, true)] {
            let _clock = crate::InjectedClock::set(1_800_000_000_000);
            let h = Harness::new("media-batch2-select");
            let keys = ["fal", "replicate"]
                .into_iter()
                .map(|provider| {
                    let mut row = key(&format!("fixture-{provider}"));
                    row.provider_ids = vec![provider.into()];
                    row
                })
                .collect();
            h.set_credentials(media_credentials(keys));
            let snapshot = Capture::read(golden).media_snapshot();
            apply_mapped_catalog(h.store(), &snapshot, Some(&h.credentials()), None).unwrap();
            declare(&MEDIA);
            let route = h.bind(reserved("colliculus"), None).await;
            let mut answers = Vec::new();
            for (kind, model, _) in MEDIA {
                assert_eq!(
                    h.credentials()
                        .lock()
                        .unwrap()
                        .wire_api_models
                        .contains(model),
                    endpoint
                );
                let mut params = json!({"consumer":format!("colliculus.{kind}"),"kind":kind,
                    "privacy":"remote_allowed","requirements":{}});
                for pin in [None, Some(model)] {
                    if let Some(pin) = pin {
                        params["pin"] = json!(pin);
                    }
                    let mut answer = select(&route, &params).await;
                    if let Some(pin) = pin {
                        let (provider, model) = pin.split_once('/').unwrap();
                        assert_eq!(answer["engine"]["provider"], provider);
                        assert_eq!(answer["engine"]["model"], model);
                    }
                    answer.as_object_mut().unwrap().remove("decision_id");
                    answers.push(answer);
                }
            }
            observations.push(answers);
        }
        assert_eq!(observations[0], observations[1]);
    })
    .await;
}
