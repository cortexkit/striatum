//! Resident memory of the real program after starts on an empty store, with a
//! stand-in Model Catalog that serves 12,193 models, as many as the real one
//! did when this was written. Linux only and opt-in:
//! `cargo test --release --test it resident_memory -- --ignored --nocapture`.
//! It prints figures and asserts none.
//!
//! `STRIATUM_MEASURED_BINARY` measures another build of `ck-striatum`, and
//! `STRIATUM_MEASURED_ENV` (`NAME=value`, comma separated) sets its variables,
//! for example `MALLOC_ARENA_MAX=1`.
#![cfg(target_os = "linux")]

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use serde_json::{json, Value};
use subc_protocol::{Flags, Frame, FrameType, Priority};
use subc_transport::{authenticate_server, read_frame, write_frame};
use tokio::net::{TcpListener, TcpStream};

use super::managed_settings::{launch_with_listener, DAEMON_ID, DEADLINE, KEY};
use super::routing_child_tests::StartupTrace;

const MODELS: usize = 12_193;
const PAGE: usize = 1_000;
const CHANNEL: u16 = 9;

struct Catalog {
    chat: String,
    media: Vec<String>,
    version: AtomicI64,
    /// Finished whole-catalog reads.
    reads: AtomicUsize,
}

impl Catalog {
    fn new() -> Self {
        let samples: Value =
            serde_json::from_str(include_str!("../../fixtures/served-payloads.json")).unwrap();
        let rows = |keep: &dyn Fn(&Value) -> bool| -> Vec<String> {
            samples
                .as_object()
                .unwrap()
                .values()
                .filter_map(|case| case["response"]["models"].as_object())
                .flat_map(|models| models.values())
                .filter(|row| keep(row))
                .map(Value::to_string)
                .collect()
        };
        let mut chat = samples["catalog.get — one model, current"]["response"]["models"]
            .as_object()
            .unwrap()
            .values()
            .next()
            .unwrap()
            .clone();
        chat.as_object_mut()
            .unwrap()
            .remove("quality.decommissioned");
        Self {
            chat: chat.to_string(),
            media: rows(&|row| {
                row["existence"] == "present"
                    && matches!(
                        row["model.type"].as_str(),
                        Some("image" | "video" | "speech" | "transcription")
                    )
            }),
            version: AtomicI64::new(1),
            reads: AtomicUsize::new(0),
        }
    }

    fn page(&self, first: usize) -> Vec<u8> {
        let last = (first + PAGE).min(MODELS);
        let rows = (first..last)
            .map(|i| {
                let row = if i % 8 == 0 {
                    &self.media[i / 8 % self.media.len()]
                } else {
                    &self.chat
                };
                format!("\"provider-{}/model-{i}\":{row}", i % 120)
            })
            .collect::<Vec<_>>()
            .join(",");
        let next = if last < MODELS {
            format!(",\"next_page_token\":\"{last}\"")
        } else {
            self.reads.fetch_add(1, Ordering::SeqCst);
            String::new()
        };
        format!(
            "{{\"result\":{{\"source\":\"models.dev\",\"catalog_version\":{},\"resolved_at_ms\":1,\
             \"quality_scores\":{{\"graded_by\":\"operator\",\"graded_at_ms\":1}},\
             \"models\":{{{rows}}}{next}}}}}",
            self.version.load(Ordering::SeqCst)
        )
        .into_bytes()
    }

    fn answer(&self, request: &Value) -> Vec<u8> {
        let arguments = &request["arguments"];
        let reply = match request["name"].as_str() {
            Some("catalog.get") if arguments["paged"] == true => {
                let first = arguments["page_token"]
                    .as_str()
                    .map_or(0, |token| token.parse().unwrap());
                return self.page(first);
            }
            Some("catalog.get") => json!({"code": "no_coverage", "message": "no plan"}),
            Some("catalog.status") => json!({
                "catalog_version": self.version.load(Ordering::SeqCst)
            }),
            Some("quality.grades") => json!({"grades": []}),
            _ => json!({"prices": []}),
        };
        serde_json::to_vec(&json!({ "result": reply })).unwrap()
    }
}

fn frame(to: &Frame, ty: FrameType, body: Vec<u8>) -> Frame {
    Frame::build_with_version(
        to.header.ver,
        ty,
        Flags::new(false, Priority::Passive, false),
        to.header.channel,
        to.header.epoch,
        to.header.corr,
        body,
    )
    .unwrap()
}

/// One connection to the daemon: only the Model Catalog can be reached.
async fn serve(mut stream: TcpStream, catalog: Arc<Catalog>) {
    if authenticate_server(&mut stream, &KEY, &DAEMON_ID, "0.50.17", DEADLINE)
        .await
        .is_err()
    {
        return;
    }
    while let Ok(Some(request)) = read_frame(&mut stream).await {
        if request.header.ty != FrameType::Request {
            continue;
        }
        let body: Value = serde_json::from_slice(&request.body).unwrap_or_default();
        let reply = if request.header.channel == CHANNEL {
            frame(&request, FrameType::Response, catalog.answer(&body))
        } else if body["op"] == "route.open" && body["target"]["module_id"] == "fusiform" {
            let opened = json!({"route_channel": CHANNEL, "route_epoch": 1});
            frame(
                &request,
                FrameType::Response,
                serde_json::to_vec(&opened).unwrap(),
            )
        } else {
            let refused = json!({"code": "target_unavailable", "message": "not installed"});
            frame(
                &request,
                FrameType::Error,
                serde_json::to_vec(&refused).unwrap(),
            )
        };
        if write_frame(&mut stream, &reply).await.is_err() {
            return;
        }
    }
}

/// Resident memory in KiB, by what owns it.
fn print_memory(pid: u32, stage: &str) {
    let maps = std::fs::read_to_string(format!("/proc/{pid}/smaps")).unwrap();
    let mut sums: BTreeMap<&str, u64> = BTreeMap::new();
    let mut owner = "";
    let mut arena_end = 0;
    let mut arenas = 0;
    for line in maps.lines() {
        let mut fields = line.split_whitespace();
        let first = fields.next().unwrap_or_default();
        if let Some((start, end)) = first.split_once('-').filter(|_| !first.ends_with(':')) {
            let address = |text| u64::from_str_radix(text, 16).unwrap();
            let (start, end) = (address(start), address(end));
            let name = fields.nth(4).unwrap_or_default();
            // A secondary glibc arena is a reservation of at most 64 MiB on a
            // 64 MiB boundary, readable up to its top and unreadable after it.
            const ARENA: u64 = 64 << 20;
            owner = if name == "[heap]" {
                "main_arena"
            } else if name.starts_with('/') {
                "files"
            } else if name == "[stack]" {
                "stacks"
            } else if name.is_empty() && start % ARENA == 0 && line.contains(" rw-p ") {
                arenas += 1;
                arena_end = end;
                "thread_arenas"
            } else if name.is_empty() && start == arena_end {
                "thread_arenas"
            } else {
                "other_anonymous"
            };
        } else if first == "Rss:" {
            *sums.entry(owner).or_default() += fields.next().unwrap().parse::<u64>().unwrap();
        } else if first == "Anonymous:" {
            *sums.entry("all_anonymous").or_default() +=
                fields.next().unwrap().parse::<u64>().unwrap();
        }
    }
    let total: u64 = sums
        .iter()
        .filter(|(owner, _)| **owner != "all_anonymous")
        .map(|(_, rss)| rss)
        .sum();
    let threads = std::fs::read_dir(format!("/proc/{pid}/task"))
        .unwrap()
        .count();
    println!("RESIDENT stage={stage} rss_kib={total} {sums:?} arenas={arenas} threads={threads}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "resident memory report; run alone on Linux"]
async fn empty_store_resident_memory() {
    let scratch = cortexkit_test_support::ScratchDir::new("resident-memory");
    let config = scratch.join("conf/cortexkit/striatum.jsonc");
    std::fs::create_dir_all(config.parent().unwrap()).unwrap();
    std::fs::write(&config, r#"{"catalog":{"poll_ms":2000}}"#).unwrap();
    let binary = std::env::var_os("STRIATUM_MEASURED_BINARY").map_or_else(
        || {
            cortexkit_test_support::stage_test_binary(std::path::Path::new(env!(
                "CARGO_BIN_EXE_ck-striatum"
            )))
        },
        |other| cortexkit_test_support::stage_test_binary(std::path::Path::new(&other)),
    );
    let mut command = cortexkit_test_support::fenced_command(&binary, scratch.path());
    command
        .env("XDG_CONFIG_HOME", scratch.join("conf"))
        .env_remove("SUBC_MODULE_ID");
    for setting in std::env::var("STRIATUM_MEASURED_ENV")
        .unwrap_or_default()
        .split(',')
    {
        if let Some((name, value)) = setting.split_once('=') {
            command.env(name, value);
        }
    }
    let catalog = Arc::new(Catalog::new());
    let (child, mut peer, hello, listener): (_, _, _, TcpListener) =
        launch_with_listener(scratch.path(), command, vec![], &mut StartupTrace::new()).await;
    let pid = child.id().unwrap();
    let served = Arc::clone(&catalog);
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            tokio::spawn(serve(stream, Arc::clone(&served)));
        }
    });
    // A bound route starts the task profile rebuild.
    let bind = json!({
        "op": "route.bind", "route_channel": 317, "epoch": 42,
        "target": {"kind": "management_surface", "module_id": "striatum"},
        "identity": {"project_root": scratch.path(), "harness": "test", "session": "memory"}
    });
    let bind = Frame::build_with_version(
        hello.header.ver,
        FrameType::Request,
        Flags::new(false, Priority::Passive, false),
        0,
        0,
        81,
        serde_json::to_vec(&bind).unwrap(),
    )
    .unwrap();
    write_frame(&mut peer, &bind).await.unwrap();
    tokio::spawn(async move { while let Ok(Some(_)) = read_frame(&mut peer).await {} });

    for reads in [1, 2, 3, 6, 10] {
        while catalog.reads.load(Ordering::SeqCst) < reads {
            // Another version makes the next poll read the whole catalog again.
            catalog.version.store(
                1 + catalog.reads.load(Ordering::SeqCst) as i64,
                Ordering::SeqCst,
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        // Long enough for the apply and for a throttled trim after it.
        let version = catalog.version.load(Ordering::SeqCst);
        tokio::time::sleep(Duration::from_secs(12)).await;
        assert_eq!(catalog.version.load(Ordering::SeqCst), version);
        print_memory(pid, &format!("reads-{reads}"));
    }
    if std::env::var_os("STRIATUM_MEASURED_LOG").is_some() {
        eprintln!("{}", child.stderr());
    }
}
