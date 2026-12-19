//! The catalog keeps served `time_windows` in memory: a whole-catalog read
//! replaces every provider's schedules, and a billing-plane read replaces only
//! its own provider's. The schedules are Fusiform's real replies, copied from
//! its served-payloads golden at commit 62368b98 into striatum-core's
//! `tests/fixtures/fusiform-time-windows-62368b98.json`.

use serde_json::{json, Value};

use super::PlaneCatalog;

const GOLDEN: &str =
    include_str!("../../../striatum-core/tests/fixtures/fusiform-time-windows-62368b98.json");
const DEEPSEEK: &str = "catalog.get — time windows: DeepSeek peak rates and both schedules";
const OLLAMA: &str = "catalog.get — time windows: Ollama Cloud scoped to its DeepSeek rows";

/// Monday 2026-10-12: 02:00Z is a DeepSeek peak, 15:00Z an Ollama Cloud peak.
const MONDAY_0200: i64 = 1_791_770_400_000;
const MONDAY_1500: i64 = 1_791_817_200_000;

fn windows(case: &str) -> Vec<Value> {
    let golden: Value = serde_json::from_str(GOLDEN).unwrap();
    golden["cases"][case]["time_windows"]
        .as_array()
        .unwrap()
        .clone()
}

fn whole_catalog(time_windows: Value) -> Vec<u8> {
    serde_json::to_vec(&json!({
        "catalog_version": 1, "resolved_at_ms": 0, "models": {}, "time_windows": time_windows
    }))
    .unwrap()
}

fn plane(provider: &str, time_windows: Option<Vec<Value>>) -> Vec<u8> {
    let mut reply = json!({
        "catalog_version": 1, "resolved_at_ms": 0, "source": "fixture",
        "plane": {"provider_id": provider, "auth_method": "apikey", "kind": "upstream"},
        "models": {}
    });
    if let Some(time_windows) = time_windows {
        reply["time_windows"] = json!(time_windows);
    }
    serde_json::to_vec(&reply).unwrap()
}

fn deepseek_peak(catalog: &PlaneCatalog) -> Option<f64> {
    catalog
        .time_windows_for("deepseek/deepseek-flash")
        .multiplier_at(MONDAY_0200)
}

fn ollama_peak(catalog: &PlaneCatalog) -> Option<f64> {
    catalog
        .time_windows_for("ollama-cloud/deepseek-v4.1-flash")
        .multiplier_at(MONDAY_1500)
}

#[test]
fn whole_catalog_read_publishes_every_providers_schedules() {
    let both: Vec<Value> = windows(DEEPSEEK)
        .into_iter()
        .chain(windows(OLLAMA))
        .collect();
    let catalog = PlaneCatalog::default().with_test_catalog(&whole_catalog(json!(both)));
    assert_eq!(deepseek_peak(&catalog), Some(2.0));
    assert_eq!(ollama_peak(&catalog), Some(2.0));
    assert_eq!(
        catalog
            .time_windows_for("ollama-cloud/kimi-k3")
            .multiplier_at(MONDAY_1500),
        None,
        "the Ollama Cloud schedule lists its models"
    );
    assert_eq!(
        catalog
            .time_windows_for("deepseek/deepseek-flash")
            .multiplier_at(MONDAY_1500),
        None,
        "15:00Z is off-peak for DeepSeek"
    );

    // A later whole-catalog read that serves no schedules clears them all.
    let catalog = catalog.with_test_catalog(&whole_catalog(json!([])));
    assert_eq!(deepseek_peak(&catalog), None);
    assert_eq!(ollama_peak(&catalog), None);
}

#[test]
fn plane_read_replaces_only_its_own_providers_schedules() {
    let catalog = PlaneCatalog::default()
        .with_test_catalog(&whole_catalog(json!(windows(OLLAMA))))
        .with_test_plane(&plane("deepseek", Some(windows(DEEPSEEK))));
    assert_eq!(deepseek_peak(&catalog), Some(2.0));
    assert_eq!(ollama_peak(&catalog), Some(2.0));

    // The provider's plane no longer serves a schedule: only its own entry goes.
    let catalog = catalog.with_test_plane(&plane("deepseek", None));
    assert_eq!(deepseek_peak(&catalog), None);
    assert_eq!(ollama_peak(&catalog), Some(2.0));

    // A plane speaks only for its own provider, even if it served another's.
    let catalog = catalog.with_test_plane(&plane("deepseek", Some(windows(OLLAMA))));
    assert_eq!(ollama_peak(&catalog), Some(2.0));
    assert_eq!(deepseek_peak(&catalog), None);
}

#[test]
fn quota_proxy_plane_never_erases_provider_time_windows() {
    let quota_proxy = serde_json::to_vec(&json!({
        "catalog_version": 1, "resolved_at_ms": 0, "source": "fixture",
        "plane": {"provider_id": "deepseek", "auth_method": "oauth", "kind": "quota_proxy"},
        "models": {}
    }))
    .unwrap();
    let catalog = PlaneCatalog::default()
        .with_test_catalog(&whole_catalog(json!(windows(DEEPSEEK))))
        .with_test_plane(&quota_proxy);
    assert_eq!(
        deepseek_peak(&catalog),
        Some(2.0),
        "a subscription quota_proxy plane omits time_windows and must not clear them"
    );
}

#[test]
fn malformed_schedules_never_fail_the_catalog_read() {
    let mut served = windows(DEEPSEEK);
    served.insert(0, json!({"provider": "deepseek", "window": "peak"}));
    let catalog = PlaneCatalog::default().with_test_catalog(&whole_catalog(json!(served)));
    assert_eq!(
        deepseek_peak(&catalog),
        Some(2.0),
        "the readable entries stay"
    );

    let catalog = PlaneCatalog::default().with_test_catalog(&whole_catalog(json!("not a list")));
    assert_eq!(deepseek_peak(&catalog), None);
    let catalog = PlaneCatalog::default().with_test_plane(&plane("deepseek", Some(vec![json!(7)])));
    assert_eq!(deepseek_peak(&catalog), None);
}
