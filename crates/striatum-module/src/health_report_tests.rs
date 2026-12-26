use std::sync::{Arc, Mutex};

use serde_json::{json, Value};
use striatum_store::StorageFault;
use subc_protocol::session::HEALTH_SUMMARY_MAX_CHARS;

use super::*;
use crate::{
    broca_credentials::BrocaCredentials, fusiform_catalog::PlaneCatalog, managed_settings::Problem,
    storage_answers, QuotaCache, SharedBrocaCredentials,
};

/// Words that only somebody who knows how routing is built understands.
const INNER_WORDS: [&str; 12] = [
    "astrocyte",
    "billing",
    "broca",
    "claustrum",
    "credential listing",
    "fusiform",
    "insula",
    "lock poisoned",
    "plane",
    "quota",
    "snapshot",
    "trust",
];

/// Why the CortexKit service would drop this sentence, or a person not
/// understand it.
fn broken_rule(summary: &str) -> Option<&'static str> {
    if summary.trim().is_empty() || summary.chars().count() > HEALTH_SUMMARY_MAX_CHARS {
        return Some("length");
    }
    if summary
        .chars()
        .any(|ch| ch.is_control() || matches!(ch, '\u{2028}' | '\u{2029}' | '{' | '['))
    {
        return Some("characters");
    }
    // Text, a command in backticks, and the full stop.
    let command = match summary.split('`').collect::<Vec<_>>()[..] {
        [_] => None,
        [_, command, "."] if command.len() > 3 && command.starts_with("ck ") => Some(command),
        _ => return Some("backticks"),
    };
    let text = summary
        .replace(command.unwrap_or_default(), "")
        .to_lowercase();
    if INNER_WORDS.iter().any(|word| text.contains(word)) {
        return Some("inner word");
    }
    // One sentence, about something that a person has seen the name of.
    (!text.contains("ai model routing") || text.trim_end_matches('.').contains(". "))
        .then_some("wording")
}

#[track_caller]
pub(crate) fn assert_for_a_person(summary: &str) {
    assert_eq!(broken_rule(summary), None, "{summary}");
}

#[test]
fn the_check_of_a_sentence_finds_each_broken_rule() {
    let long = format!("AI Model Routing {}.", "a".repeat(HEALTH_SUMMARY_MAX_CHARS));
    for (summary, expected) in [
        ("", Some("length")),
        (long.as_str(), Some("length")),
        ("AI Model Routing\nwaits.", Some("characters")),
        ("AI Model Routing got {}.", Some("characters")),
        (
            "Run `ck health`, AI Model Routing waits.",
            Some("backticks"),
        ),
        (
            "AI Model Routing waits; run `rm example`.",
            Some("backticks"),
        ),
        ("AI Model Routing has no quota.", Some("inner word")),
        ("AI Model Routing waits. It goes on.", Some("wording")),
        ("It waits.", Some("wording")),
        ("AI Model Routing waits; run `ck config status`.", None),
    ] {
        assert_eq!(broken_rule(summary), expected, "{summary}");
    }
}

#[test]
fn every_storage_fault_and_settings_problem_has_its_own_sentence() {
    let mut summaries = Vec::new();
    for fault in [
        StorageFault::DiskFull,
        StorageFault::Locked,
        StorageFault::OtherProcess,
        StorageFault::NoAccess,
        StorageFault::Disk,
        StorageFault::Damaged,
    ] {
        for concern in [
            storage_answers::while_serving(fault),
            storage_answers::while_starting(fault),
        ] {
            assert_eq!(concern.area, Area::Storage, "{fault:?}");
            // Only for damage does a person need steps that no sentence holds.
            assert_eq!(
                concern.summary.ends_with("run `ck doctor --full`."),
                fault == StorageFault::Damaged,
                "{concern:?}"
            );
            summaries.push(concern.summary);
        }
    }
    for problem in [
        Problem::Rejected {
            reason: "unknown field `colour` in {\"example\": [1]}".into(),
            file: "striatum.jsonc".into(),
        },
        Problem::Withheld {
            reason: "not approved yet".into(),
        },
    ] {
        for concern in [problem.while_serving(), problem.while_starting()] {
            assert_eq!(concern.area, Area::Settings, "{problem:?}");
            assert!(
                concern.summary.ends_with("run `ck config status`."),
                "{concern:?}"
            );
            summaries.push(concern.summary);
        }
    }
    for summary in &summaries {
        assert_for_a_person(summary);
    }
    let count = summaries.len();
    summaries.sort_unstable();
    summaries.dedup();
    assert_eq!(summaries.len(), count, "two states share a sentence");
}

#[test]
fn every_state_of_the_login_list_has_its_own_sentence() {
    const NOW: u64 = 1_000;
    let row = |provider: Option<&str>| cortexkit_claustrum_client::ListedCredential {
        id: "apikey:example:second".into(),
        categories: vec!["llm-provider".into()],
        credential_type: "apikey".into(),
        state: "active".into(),
        provider_ids: provider.into_iter().map(str::to_owned).collect(),
        ..Default::default()
    };
    let listed = |credentials, unreadable: &[&str]| {
        let mut list = BrocaCredentials::default();
        list.apply_listing(
            &cortexkit_claustrum_client::ScopedCredentialListing {
                view: "view".into(),
                credentials,
                undecodable_credentials: unreadable.iter().map(|&id| id.into()).collect(),
                ..Default::default()
            },
            NOW,
        );
        list
    };
    let summary = |list: &BrocaCredentials, now| list.health_report(now).summary;
    let known = listed(vec![row(Some("example"))], &[]);
    assert_eq!(summary(&known, NOW), None);
    // A new computer has no logins, and that is no problem.
    assert_eq!(summary(&listed(Vec::new(), &[]), NOW), None);
    for (summary, expected) in [
        (
            summary(&BrocaCredentials::default(), NOW),
            "hasn't received the list",
        ),
        (
            summary(&known, NOW + 16 * 60_000),
            "no answer from the Credential Vault",
        ),
        (
            summary(&listed(vec![row(None)], &[]), NOW),
            "finds no login",
        ),
        (
            summary(&listed(vec![row(Some("example"))], &["second"]), NOW),
            "couldn't read some entries",
        ),
    ] {
        let summary = summary.expect(expected);
        assert_for_a_person(&summary);
        assert!(summary.contains(expected), "{summary}");
    }
}

#[test]
fn a_failed_reading_of_usage_limits_has_its_own_sentence() {
    let mut cache = QuotaCache {
        source: crate::quota_cache::QuotaSource::for_test(Some(true)),
        ..Default::default()
    };
    let concern = |cache: &QuotaCache| crate::quota_health(cache, crate::now_ms()).0;
    assert_eq!(concern(&cache), None);
    crate::quota_cache::record_quota_refresh_failure(&mut cache, "usage.get", "broken [1]");
    let failed = concern(&cache).unwrap();
    assert_eq!(failed.area, Area::Usage);
    assert_for_a_person(failed.summary);
    assert!(failed.summary.starts_with("The last try"), "{failed:?}");
    cache.refreshed_at_ms = 1;
    let stale = concern(&cache).unwrap();
    assert!(stale.summary.contains("no new readings"), "{stale:?}");
}

async fn health_check(
    credentials: &SharedBrocaCredentials,
    quota: &Arc<Mutex<QuotaCache>>,
    not_ready: Option<Concern>,
    problems: Vec<Concern>,
) -> Value {
    let (writer, mut replies) = tokio::sync::mpsc::channel(1);
    let frame = crate::Frame::build(
        crate::FrameType::Request,
        crate::control_flags(),
        0,
        0,
        1,
        serde_json::to_vec(&json!({"op": "health.check"})).unwrap(),
    )
    .unwrap();
    crate::route_transport::handle_control_request_with_readiness(
        frame,
        &writer,
        &Default::default(),
        &Arc::new(Mutex::new(crate::CatalogReachHealth::new(600_000))),
        credentials,
        quota,
        not_ready,
        problems,
    )
    .await
    .unwrap();
    serde_json::from_slice(&replies.recv().await.unwrap().body).unwrap()
}

/// Everything is wrong at first. Then the most important problem ends, one
/// after the other.
#[tokio::test]
async fn a_person_hears_about_the_most_important_problem_and_nothing_when_all_is_well() {
    let settings = Problem::Withheld {
        reason: "not approved yet".into(),
    };
    let start = Concern {
        area: Area::Start,
        note: "loading".into(),
        summary: "AI Model Routing starts.",
    };
    let full = storage_answers::while_serving(StorageFault::DiskFull);
    let expected = [
        full.summary,
        settings.while_serving().summary,
        start.summary,
        "The Model Catalog withdrew its model list, so AI Model Routing takes no new requests; running work goes on, and new requests work again by themselves once there is a valid list.",
        "AI Model Routing hasn't received the list of your logins from the Credential Vault yet; it keeps asking by itself and until then uses the last list it knows, if there is one.",
        "AI Model Routing has no prices from the Model Catalog yet; new requests have to wait until they arrive, and it keeps asking by itself.",
        "AI Model Routing has had no new readings from Usage Limits for over 15 minutes; it still chooses models but may not know how much of your limits is left, and keeps trying by itself.",
    ];
    for solved in 0..=expected.len() {
        let present = |place: usize| place >= solved;
        let credentials = if present(4) {
            Arc::new(Mutex::new(BrocaCredentials::default()))
        } else {
            crate::tests::mapped_broca_credentials("example")
        };
        {
            let mut credentials = credentials.lock().unwrap();
            credentials.catalog_trust.restore(present(3));
            if present(5) {
                credentials.billing_catalog = Default::default();
            } else {
                credentials.publish_billing_catalog(PlaneCatalog::ordinary_test_catalog(&[]));
            }
        }
        let quota = Arc::new(Mutex::new(QuotaCache {
            refreshed_at_ms: u64::from(present(6)),
            ..Default::default()
        }));
        let problems = [
            present(1).then(|| settings.while_serving()),
            present(0).then(|| full.clone()),
        ];
        let health = health_check(
            &credentials,
            &quota,
            present(2).then(|| start.clone()),
            problems.into_iter().flatten().collect(),
        )
        .await;

        assert_eq!(
            health.get("summary").and_then(Value::as_str),
            expected.get(solved).copied(),
            "{solved} solved: {health}"
        );
        let Some(summary) = expected.get(solved) else {
            assert_eq!(health["status"], "ok", "{health}");
            assert!(health.get("detail").is_none(), "{health}");
            continue;
        };
        assert_for_a_person(summary);
        assert_eq!(health["status"], "degraded", "{health}");
        // Operators read every problem that is present, in this order.
        let detail = health["detail"].as_str().unwrap();
        let mut rest = detail;
        for (note, place) in [
            ("credential listing unavailable", 4),
            ("; routing pricing not ready", 5),
            ("; model list withdrawn", 3),
            ("; quota snapshot stale", 6),
            ("; routing keeps its last settings", 1),
            ("; routing can't save its data, because the disk is full", 0),
            ("; loading", 2),
        ] {
            // The first note of a report has nothing before it.
            let note = match rest.len() == detail.len() {
                true => note.trim_start_matches("; "),
                false => note,
            };
            assert_eq!(rest.contains(note), present(place), "{note}: {detail}");
            if let Some((_, after)) = rest.split_once(note) {
                rest = after;
            }
        }
    }
}

/// Notes that say why nothing is wrong stay with the operators.
#[tokio::test]
async fn a_note_without_a_problem_makes_no_sentence() {
    let credentials = crate::tests::mapped_broca_credentials("example");
    let quota = Arc::new(Mutex::new(QuotaCache {
        source: crate::quota_cache::QuotaSource::for_test(Some(false)),
        ..Default::default()
    }));
    let health = health_check(&credentials, &quota, None, Vec::new()).await;
    assert_eq!(health["status"], "ok", "{health}");
    assert_eq!(health["detail"], "no quota module");
    assert!(health.get("summary").is_none(), "{health}");
}

#[tokio::test]
async fn a_state_that_only_a_restart_ends_says_so() {
    fn poison<T: Send + 'static>(shared: &Arc<Mutex<T>>) {
        let shared = Arc::clone(shared);
        std::thread::spawn(move || {
            let _held = shared.lock().unwrap();
            panic!("the test poisons this lock");
        })
        .join()
        .unwrap_err();
    }
    let credentials = crate::tests::mapped_broca_credentials("example");
    let quota = Arc::new(Mutex::new(QuotaCache::default()));
    poison(&quota);
    let usage = health_check(&credentials, &quota, None, Vec::new()).await;
    poison(&credentials);
    let logins = health_check(&credentials, &quota, None, Vec::new()).await;
    for (health, subject) in [(usage, "your limits"), (logins, "your logins")] {
        assert_eq!(health["status"], "degraded", "{health}");
        let summary = health["summary"].as_str().unwrap();
        assert_for_a_person(summary);
        assert!(
            summary.contains(subject) && summary.ends_with("run `ck module restart striatum`."),
            "{summary}"
        );
    }
}
