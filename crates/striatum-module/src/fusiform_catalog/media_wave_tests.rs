use super::{decode::CatalogPage, decode_catalog_get, CatalogSnapshot};
use serde::Deserialize;
use serde_json::{value::RawValue, Value};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, sync::Arc};

pub(crate) const GOLDEN: &[u8] =
    include_bytes!("../../fixtures/fusiform-media-wave1/served-payloads-d274be5a.json");
pub(crate) const FLUX: &str = "fal/blackforestlabs/flux-3/text-to-image";
pub(crate) const KLING: &str = "fal/fal-ai/kling-video/v3/pro/text-to-video";
pub(crate) const MINIMAX: &str = "fal/fal-ai/minimax/speech-02-hd";
pub(crate) const WAN: &str = "replicate/wan-video/wan-2.2-t2v-fast";

struct Capture {
    case: &'static str,
    route: &'static str,
    kind: &'static str,
    reply: &'static [u8],
    sha256: &'static str,
}

const ROWS: &[Capture] = &[
    Capture {
        case: "catalog.get — curated Flux 3 Image",
        route: FLUX,
        kind: "image",
        reply: include_bytes!("../../fixtures/fusiform-media-wave1/fal-flux-3-text-to-image.json"),
        sha256: "2484551057cc56729dd821de620eaadbee23637f78e1523e86337d9cc1f8963c",
    },
    Capture {
        case: "catalog.get — curated Kling Video v3 Pro",
        route: KLING,
        kind: "video",
        reply: include_bytes!(
            "../../fixtures/fusiform-media-wave1/fal-kling-video-v3-pro-text-to-video.json"
        ),
        sha256: "9a9fe918e90f00277b30f912f473fecc0dc8970561b1170b4f99eea737561713",
    },
    Capture {
        case: "catalog.get — curated MiniMax Speech-02 HD",
        route: MINIMAX,
        kind: "speech",
        reply: include_bytes!("../../fixtures/fusiform-media-wave1/fal-minimax-speech-02-hd.json"),
        sha256: "c4b52ffb341ab2a5215bf7588e240c15b13e14ef0b229629e86fcc8cda6c7399",
    },
    Capture {
        case: "catalog.get — curated Wan 2.2 t2v fast",
        route: WAN,
        kind: "video",
        reply: include_bytes!(
            "../../fixtures/fusiform-media-wave1/replicate-wan-2.2-t2v-fast.json"
        ),
        sha256: "d82e18732b31fced18fc15d178566e86fa2b832b4a8a26ddf751519a52611b8b",
    },
];

pub(crate) fn recorded_media_snapshot() -> Arc<CatalogSnapshot> {
    join_replies(ROWS.iter().map(|row| row.reply))
}

pub(crate) fn join_replies<'a>(
    replies: impl IntoIterator<Item = &'a [u8]>,
) -> Arc<CatalogSnapshot> {
    let mut pages = replies
        .into_iter()
        .map(|reply| CatalogPage::read(reply, true).unwrap());
    let mut first = pages.next().unwrap();
    for page in pages {
        first.append(page).unwrap();
    }
    first.finish().unwrap()
}

#[derive(Deserialize)]
struct Exchange<'a> {
    #[serde(borrow)]
    response: Option<&'a RawValue>,
}

pub(crate) fn chat_and_media_snapshot(golden: &[u8], has_media_wave: bool) -> Arc<CatalogSnapshot> {
    let cases: BTreeMap<String, Exchange<'_>> = serde_json::from_slice(golden).unwrap();
    let chat = [
        "catalog.get — cache lifetimes anthropic/claude-opus-5-5",
        "catalog.get — cache lifetimes openai/gpt-6.1-sol",
        "catalog.get — Gemini 4 Hydrogen full row",
        "apikey luna — published cache-write",
    ];
    let reply = |name| cases[name].response.unwrap().get().as_bytes();
    // The full golden records many independent times and query shapes, not a
    // single paged catalog. Join only complete rows from the same cursor.
    assert!(ROWS
        .iter()
        .all(|row| cases.contains_key(row.case) == has_media_wave));
    let media = ROWS.iter().filter(|_| has_media_wave).map(|row| row.case);
    join_replies(chat.into_iter().chain(media).map(reply))
}

#[test]
fn media_wave_catalog_rows_survive_single_and_paged_reads() {
    let golden: BTreeMap<String, Exchange<'_>> = serde_json::from_slice(GOLDEN).unwrap();
    let paged = recorded_media_snapshot();
    assert!(paged.retained.is_empty());
    assert_eq!(paged.facts.len(), ROWS.len());
    for row in ROWS {
        assert_eq!(format!("{:x}", Sha256::digest(row.reply)), row.sha256);
        let payload: Value = serde_json::from_slice(row.reply).unwrap();
        let captured: Value =
            serde_json::from_str(golden[row.case].response.unwrap().get()).unwrap();
        assert_eq!(payload, captured, "{}", row.route);

        let single = decode_catalog_get(row.reply).unwrap();
        assert!(single.retained.is_empty(), "{}", row.route);
        assert_eq!(single.facts.len(), 1, "{}", row.route);
        let model = paged.model(row.route).unwrap();
        assert_eq!(single.model(row.route), Some(model));
        assert!(model.present, "{}", row.route);
        assert_eq!(model.model_type.as_deref(), Some(row.kind));
        assert_eq!(model.auth_methods.as_deref().unwrap(), ["apikey"]);

        // Media rates charge for units such as images or seconds, not tokens.
        // The media view keeps each selector key but normalizes the price.
        assert!(paged.rates[row.route].rates.is_empty());
        let rates = paged.media_rates(row.route).unwrap();
        let wire_rates: Vec<_> = payload["models"][row.route]
            .as_object()
            .unwrap()
            .iter()
            .filter(|(key, _)| key.starts_with("rate."))
            .collect();
        assert!(!wire_rates.is_empty());
        assert_eq!(rates.len(), wire_rates.len());
        assert_eq!(single.media_rates(row.route), Some(rates));
        for (key, wire_rate) in wire_rates {
            let rate = &rates[key];
            assert_eq!(rate.state.as_deref(), Some("priced"), "{key}");
            assert_eq!(rate.per, wire_rate["per"].as_u64(), "{key}");
            assert!(rate.unit_price.is_some_and(|price| price > 0.0), "{key}");
        }
    }
    for (route, duration, ratios, audio) in [
        (KLING, 15_000, &["16:9", "9:16", "1:1"][..], true),
        (WAN, 7_562, &["16:9", "9:16"][..], false),
    ] {
        let video = paged.video_facts(route).unwrap();
        assert_eq!(video.max_output_duration_ms, Some(duration));
        assert_eq!(video.aspect_ratios.as_deref().unwrap(), ratios);
        assert_eq!(video.audio, Some(audio));
    }
}
