use super::{decode_catalog_get, media_wave_tests::join_replies, CatalogSnapshot};
use serde::Deserialize;
use serde_json::{json, value::RawValue, Value};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, path::Path, sync::Arc};

pub(crate) use super::media_wave_tests::GOLDEN as BEFORE;
pub(crate) const AFTER: &[u8] =
    include_bytes!("../../fixtures/fusiform-media-batch2/served-payloads-c2d5806f.json");
pub(crate) const DECISION: &str = "openai/gpt-6-luna-decisions";
pub(crate) const SOL_REPLY: &str = "catalog.get — cache lifetimes openai/gpt-6.1-sol";
const DECISION_REPLY: &str = "catalog.get — operator decision grade";
const SUMS: &str = include_str!("../../fixtures/fusiform-media-batch2/SHA256SUMS");

#[derive(Deserialize)]
struct Exchange<'a> {
    #[serde(borrow)]
    response: Option<&'a RawValue>,
}

#[derive(Deserialize)]
pub(crate) struct Capture<'a>(#[serde(borrow)] BTreeMap<String, Exchange<'a>>);

impl<'a> Capture<'a> {
    pub(crate) fn read(bytes: &'a [u8]) -> Self {
        serde_json::from_slice(bytes).unwrap()
    }

    pub(crate) fn reply(&self, case: &str) -> &'a [u8] {
        self.0[case].response.unwrap().get().as_bytes()
    }

    pub(crate) fn media_replies(&self) -> impl Iterator<Item = &'a [u8]> + '_ {
        self.0
            .keys()
            // The search case is a group of exchanges, not one media reply.
            .filter(|case| {
                case.starts_with("catalog.get — curated ")
                    && case.as_str() != "catalog.get — curated search engines"
            })
            .map(|case| self.reply(case))
    }

    pub(crate) fn media_snapshot(&self) -> Arc<CatalogSnapshot> {
        join_replies(self.media_replies())
    }

    pub(crate) fn decision_row(&self, endpoint: bool) -> Value {
        let captured: Value = serde_json::from_slice(self.reply(DECISION_REPLY)).unwrap();
        let mut row = captured["models"][DECISION].clone();
        assert_eq!(row["quality.grade.decision"], 83.0);
        // The fact-filtered capture omits existence and wire metadata. Fill in
        // a test-only selectable row; only the endpoint differs between probes.
        assert!(row.get("wire.api").is_none());
        assert!(row.get("wire.family").is_none());
        assert!(row.get("existence").is_none());
        row["existence"] = json!("present");
        row["model.type"] = json!("decision");
        row["limit.context"] = json!(200_000);
        row["capability.tool_call"] = json!(false);
        row["capability.input_modalities"] = json!(["text", "image"]);
        row["rate.input"] = json!({"state":"priced","currency":"USD","units":100,"exponent":3});
        row["rate.output"] = json!({"state":"stated_zero"});
        if endpoint {
            row["wire.api"] = json!({"from":"curated","value":"https://api.openai.com/v1"});
        }
        row
    }

    pub(crate) fn tier_snapshot(&self, decision_endpoint: bool) -> Arc<CatalogSnapshot> {
        let decision = serde_json::to_vec(&json!({"source":"models.dev","resolved_at_ms":-1,
            "catalog_version":0,"models":{(DECISION):self.decision_row(decision_endpoint)}}))
        .unwrap();
        // These captures share an identity. The added decision row uses that
        // identity so the decoder can join it with the recorded replies.
        join_replies(
            std::iter::once(decision.as_slice())
                .chain(std::iter::once(self.reply(SOL_REPLY)))
                .chain(self.media_replies()),
        )
    }
}

#[test]
fn media_batch2_catalog_keeps_all_rows_and_rate_keys() {
    assert_eq!(
        format!("{:x}", Sha256::digest(SUMS)),
        "63496bd97eb6ea41598c7d84fa9bf402f960945a10a1664735cb4591fb5a9c05"
    );
    let old = Capture::read(BEFORE).media_snapshot();
    let capture = Capture::read(AFTER);
    let new = capture.media_snapshot();
    let captured_replies: Vec<Value> = capture
        .media_replies()
        .map(|reply| serde_json::from_slice(reply).unwrap())
        .collect();
    assert!(old.retained.is_empty());
    assert!(new.retained.is_empty());
    assert_eq!((old.facts.len(), new.facts.len()), (4, 18));
    assert!(old.wire_api_models.is_empty());
    assert_eq!(new.wire_api_models.len(), 18);
    assert_eq!(old.wire_apis, new.wire_apis);
    for route in old.model_index.keys() {
        assert!(new.wire_api_models.contains(route), "{route}");
        assert_eq!(old.model(route), new.model(route));
        assert_eq!(old.media_rates(route), new.media_rates(route));
    }

    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("fixtures/fusiform-media-batch2");
    let mut count = 0;
    for line in SUMS.lines() {
        let (sha, filename) = line.split_once("  ").unwrap();
        let bytes = std::fs::read(root.join(filename)).unwrap();
        assert_eq!(format!("{:x}", Sha256::digest(&bytes)), sha, "{filename}");
        let (provider, model) = filename
            .strip_suffix(".json")
            .unwrap()
            .split_once("--")
            .unwrap();
        let route = format!("{provider}/{model}");
        let wire: Value = serde_json::from_slice(&bytes).unwrap();
        assert!(captured_replies.contains(&wire), "{route}");
        let single = decode_catalog_get(bytes).unwrap();
        assert!(single.retained.is_empty(), "{route}");
        assert_eq!(single.facts.len(), 1, "{route}");
        let fact = single.model(&route).unwrap();
        assert_eq!(new.model(&route), Some(fact));
        assert!(fact.present, "{route}");
        assert_eq!(fact.auth_methods.as_deref().unwrap(), ["apikey"]);
        assert!(new.wire_api_models.contains(&route), "{route}");
        assert!(new.rates[&route].rates.is_empty(), "{route}");

        let rates = single.media_rates(&route).unwrap();
        assert_eq!(new.media_rates(&route), Some(rates));
        let raw_rates: BTreeMap<_, _> = wire["models"][&route]
            .as_object()
            .unwrap()
            .iter()
            .filter(|(key, _)| key.starts_with("rate."))
            .collect();
        assert_eq!(
            rates.keys().collect::<Vec<_>>(),
            raw_rates.keys().copied().collect::<Vec<_>>()
        );
        assert!(!rates.is_empty(), "{route}");
        for (key, rate) in rates {
            assert_eq!(rate.state.as_deref(), Some("priced"), "{route}: {key}");
            assert_eq!(rate.per, raw_rates[key]["per"].as_u64(), "{route}: {key}");
            assert!(
                rate.unit_price.is_some_and(|price| price > 0.0),
                "{route}: {key}"
            );
        }
        count += 1;
    }
    assert_eq!(count, 14);
    let rate = &new.media_rates("revai/machine").unwrap()["rate.input_audio.per_second"];
    assert_eq!(rate.minimum, Some(15));
}
