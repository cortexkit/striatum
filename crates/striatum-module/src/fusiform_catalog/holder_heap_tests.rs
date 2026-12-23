//! What the module keeps after a start on an empty store with a full catalog.
//! Opt-in like `memory_measurements`: run one ignored test per process with
//! `--features heap-measure -- --ignored --nocapture --test-threads=1`. With
//! `STRIATUM_NATIVE_RSS` set, print the process's resident memory instead of
//! the heap blocks by holder.

use super::*;
use crate::memory_measurements::{profiler, release};

const MODELS: usize = 12_193;
const PAGE: usize = 1_000;

/// One page of a live-shaped reply, one model in eight a media model. Rows are
/// written as text, so building the input leaves no large freed JSON trees in
/// the memory being measured.
fn page(chat: &str, media: &[String], first: usize) -> Vec<u8> {
    let last = (first + PAGE).min(MODELS);
    let rows = (first..last)
        .map(|i| {
            let row = if i % 8 == 0 {
                &media[i / 8 % media.len()]
            } else {
                chat
            };
            format!("\"provider-{}/claude-sonnet-4-5-{i}\":{row}", i % 120)
        })
        .collect::<Vec<_>>()
        .join(",");
    let next = (last < MODELS)
        .then(|| format!(",\"next_page_token\":\"{last}\""))
        .unwrap_or_default();
    format!(
        "{{\"source\":\"models.dev\",\"catalog_version\":1,\"resolved_at_ms\":1,\
         \"quality_scores\":{{\"graded_by\":\"operator\",\"graded_at_ms\":1}},\
         \"models\":{{{rows}}}{next}}}"
    )
    .into_bytes()
}

fn samples() -> (String, Vec<String>) {
    let samples: Value =
        serde_json::from_str(include_str!("../../fixtures/served-payloads.json")).unwrap();
    let mut chat = samples["catalog.get — one model, current"]["response"]["models"]
        .as_object()
        .unwrap()
        .values()
        .next()
        .unwrap()
        .clone();
    // Withdrawal marks are rare in the served catalog; the sample row has one.
    chat.as_object_mut()
        .unwrap()
        .remove("quality.decommissioned");
    let media = samples
        .as_object()
        .unwrap()
        .values()
        .filter_map(|case| case["response"]["models"].as_object())
        .flat_map(|models| models.values())
        .filter(|row| {
            row["existence"] == "present"
                && matches!(
                    row["model.type"].as_str(),
                    Some("image" | "video" | "speech" | "transcription")
                )
        })
        .map(Value::to_string)
        .collect();
    (chat.to_string(), media)
}

fn read(chat: &str, media: &[String]) -> Arc<CatalogSnapshot> {
    let mut whole: Option<decode::CatalogPage> = None;
    for first in (0..MODELS).step_by(PAGE) {
        let bytes = page(chat, media, first);
        let next = decode::CatalogPage::read(&bytes, true).unwrap();
        match whole.as_mut() {
            Some(whole) => whole.append(next).unwrap(),
            None => whole = Some(next),
        }
    }
    whole.unwrap().finish().unwrap()
}

fn resident(stage: &str) {
    let status = std::fs::read_to_string("/proc/self/status").unwrap();
    let field = |name: &str| {
        status
            .lines()
            .find_map(|line| line.strip_prefix(name))
            .unwrap()
            .trim()
            .to_owned()
    };
    println!(
        "NATIVE_RSS stage={stage} rss={} anon={}",
        field("VmRSS:"),
        field("RssAnon:")
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "holders after a start on an empty store; run alone"]
async fn empty_store_start_holders() {
    let native = std::env::var_os("STRIATUM_NATIVE_RSS").is_some();
    let resident = |stage: &str| {
        if native {
            resident(stage)
        }
    };
    let (chat, media) = samples();
    println!("COUNTS models={MODELS} media_samples={}", media.len());
    let scratch = cortexkit_test_support::ScratchDir::new("empty-start-holders");
    let config = scratch.join("striatum.jsonc");
    std::fs::write(&config, "{}").unwrap();
    resident("test process");
    let profile = (!native).then(|| profiler("empty-start-holders"));
    let live = |stage: &str| {
        if !native {
            let stats = dhat::HeapStats::get();
            println!(
                "HEAP live_after={stage} bytes={} blocks={}",
                stats.curr_bytes, stats.curr_blocks
            );
        }
    };
    let store = Arc::new(
        SqliteRouteStateStore::open(&striatum_store::dev_descriptor(
            "empty-start-holders",
            scratch.join("store.db").to_string_lossy(),
        ))
        .unwrap(),
    );
    live("store open");
    resident("store open");
    crate::account_state::initialize(store.as_ref()).unwrap();
    live("account state");
    resident("account state");
    let credentials = Arc::new(Mutex::new(
        crate::broca_credentials::BrocaCredentials::default(),
    ));
    let accounts = Arc::new(Mutex::new(
        crate::account_quota::AccountQuotaState::default(),
    ));
    crate::account_quota::refresh_serving_methods(&accounts, &store, &credentials, &config);
    live("first serving methods");
    // Two applies: the second is what a new catalog version costs while the
    // previous list is still held.
    for round in ["first", "second"] {
        let snapshot = read(&chat, &media);
        live("snapshot decoded");
        resident("snapshot decoded");
        {
            let mut guard = credentials.lock().unwrap();
            let mut billing = guard.billing_catalog.clone();
            billing.version = Some(snapshot.cursor.catalog_version);
            billing.base = base_rates_after(std::mem::take(&mut billing.base), &snapshot);
            billing.replace_time_windows(&snapshot);
            guard.publish_billing_catalog(billing);
        }
        let health = Arc::new(Mutex::new(CatalogReachHealth::new(1)));
        let ladder = LadderSources::live(&config, &config);
        apply_and_report(
            &store,
            &health,
            snapshot,
            Some(&config),
            Some(&ladder),
            Some(Arc::clone(&credentials)),
            "catalog.get",
        )
        .await
        .unwrap();
        // The account roster loop republishes serving methods after each apply.
        crate::account_quota::refresh_serving_methods(&accounts, &store, &credentials, &config);
        credentials.lock().unwrap().serving_generation();
        live(&format!("{round} apply"));
        resident(&format!("{round} apply"));
    }
    if native {
        while !striatum_store::trim_memory() {
            std::thread::sleep(Duration::from_millis(100));
        }
        resident("second apply, trimmed");
        return;
    }
    // Each figure is what the process gets back when that holder goes, in this
    // order, so a shared part is counted at its last holder.
    let mut guard = credentials.lock().unwrap();
    guard.release_serving_caches_for_measurement();
    release(
        "credentials.wire_apis",
        std::mem::take(&mut guard.wire_apis),
    );
    release(
        "credentials.wire_api_models",
        std::mem::take(&mut guard.wire_api_models),
    );
    release(
        "billing_catalog",
        std::mem::take(&mut guard.billing_catalog),
    );
    let snapshot = Arc::try_unwrap(guard.catalog_snapshot.take().unwrap()).unwrap();
    snapshot.release_parts();
    release("credentials, everything else", std::mem::take(&mut *guard));
    drop(guard);
    release("store", Arc::try_unwrap(store).ok().unwrap());
    live("everything released");
    drop(profile);
}

impl CatalogSnapshot {
    fn release_parts(self) {
        println!(
            "SIZES fact={} model_rates={} media_rate={} audio={}",
            std::mem::size_of::<FusiformFactUpdate>(),
            std::mem::size_of::<ModelRates>(),
            std::mem::size_of::<MediaRate>(),
            std::mem::size_of::<AudioInputPrice>(),
        );
        release("snapshot.media_rates", self.media_rates);
        release("snapshot.rates", self.rates);
        release("snapshot.facts", self.facts);
        release("snapshot.model_index", self.model_index);
        release("snapshot.audio_input_prices", self.audio_input_prices);
        release("snapshot.input_modalities", self.input_modalities);
        release("snapshot.media_grades", self.media_grades);
        release("snapshot.names", self.names);
        release("snapshot.wire_apis", self.wire_apis);
        release("snapshot.wire_api_models", self.wire_api_models);
        release("snapshot.grades", self.grades);
        release("snapshot.media_choice_facts", self.media_choice_facts);
        release("snapshot.model_kinds", self.model_kinds);
        release("snapshot.video_facts", self.video_facts);
    }
}
