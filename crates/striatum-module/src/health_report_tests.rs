use std::sync::{Arc, Mutex};

use serde_json::{json, Value};
use striatum_store::StorageFault;
use subc_protocol::session::{ModuleControlResponse, HEALTH_SUMMARY_MAX_CHARS};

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
            storage_answers::while_serving(fault, None),
            storage_answers::while_starting(fault, None),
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
            "none of your model keys or sign-ins names a provider",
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
    health_check_elapsed(
        credentials,
        quota,
        not_ready,
        problems,
        std::time::Duration::from_secs(61),
    )
    .await
}

async fn health_check_elapsed(
    credentials: &SharedBrocaCredentials,
    quota: &Arc<Mutex<QuotaCache>>,
    not_ready: Option<Concern>,
    problems: Vec<Concern>,
    elapsed: std::time::Duration,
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
    let routes = crate::route_binding::BoundRoutes::default();
    routes.started_ago(elapsed);
    crate::route_transport::handle_control_request_with_readiness(
        frame,
        &writer,
        &routes,
        &Arc::new(Mutex::new(crate::CatalogReachHealth::new(600_000))),
        credentials,
        quota,
        not_ready.map(crate::route_transport::NotReady::Starting),
        problems,
    )
    .await
    .unwrap();
    let response = replies.recv().await.unwrap();
    assert_eq!(response.header.ty, crate::FrameType::Response);
    assert_eq!(response.header.channel, 0);
    assert_eq!(response.header.epoch, 0);
    assert_eq!(response.header.corr, 1);
    serde_json::from_slice(&response.body).unwrap()
}

#[tokio::test]
async fn startup_pending_states_are_notes_for_only_the_first_minute() {
    use crate::catalog_trust::{page_finding, CatalogTrust, Finding};
    use std::time::Duration;

    let quota = Arc::new(Mutex::new(QuotaCache::default()));
    let logins = Arc::new(Mutex::new(BrocaCredentials::api_test_credentials(&[])));
    let mut prices = BrocaCredentials::default();
    prices.apply_listing(&Default::default(), crate::now_ms());
    let prices = Arc::new(Mutex::new(prices));

    let catalog = crate::tests::mapped_broca_credentials("example");
    let scratch = cortexkit_test_support::ScratchDir::new("startup-health-catalog");
    let trust = CatalogTrust::in_test_folder(scratch.path());
    {
        let mut credentials = catalog.lock().unwrap();
        credentials.catalog_trust = trust;
        credentials.stamp_trust(Some("fixture-id"));
    }
    assert_eq!(page_finding(&catalog).await, Finding::Unanswered);

    let usage = crate::tests::mapped_broca_credentials("example");
    let failed_quota = Arc::new(Mutex::new(QuotaCache {
        source: crate::quota_cache::QuotaSource::for_test(Some(true)),
        ..Default::default()
    }));
    crate::quota_cache::record_quota_refresh_failure(
        &mut failed_quota.lock().unwrap(),
        "usage.get",
        "unavailable",
    );

    for (credentials, cache, note, summary, causes) in [
        (&logins, &quota, "broca reachability unknown: credential listing unavailable", "AI Model Routing hasn't received the list of your logins from the Credential Vault yet; it keeps asking by itself and until then uses the last list it knows, if there is one.", json!([{"code":"logins_loading","group":"wait"}])),
        (&prices, &quota, "routing pricing not ready: awaiting first billing-plane load", "AI Model Routing has no prices from the Model Catalog yet; new requests have to wait until they arrive, and it keeps asking by itself.", json!([{"code":"prices_pending","group":"wait"}])),
        (&catalog, &quota, "model list trust can't be checked", "AI Model Routing can't check yet whether its model list is still valid because the Model Catalog doesn't answer; new requests work again by themselves once it does.", json!([{"code":"catalog_unreachable","group":"connection"}])),
        (&usage, &failed_quota, "quota refresh failed:", "The last try to get readings from Usage Limits failed; AI Model Routing still chooses models but may not know how much of your limits is left, and tries again by itself.", json!([{"code":"usage_unreachable","group":"connection"}])),
    ] {
        let quiet = health_check_elapsed(credentials, cache, None, vec![], Duration::from_secs(59)).await;
        assert_eq!(quiet["status"], "ok", "{quiet}");
        assert!(quiet["detail"].as_str().unwrap().contains(note), "{quiet}");
        assert!(quiet.get("summary").is_none(), "{quiet}");
        assert!(quiet.get("causes").is_none(), "{quiet}");
        let late = health_check_elapsed(credentials, cache, None, vec![], Duration::from_secs(61)).await;
        assert_eq!(late["status"], "degraded", "{late}");
        assert_eq!(late["summary"], summary);
        assert_eq!(late["causes"], causes);
        assert!(late["detail"].as_str().unwrap().contains(note), "{late}");
    }

    let immediate = storage_answers::while_serving(StorageFault::Locked, None);
    let expected = immediate.summary;
    let mixed = health_check_elapsed(
        &logins,
        &quota,
        None,
        vec![immediate],
        Duration::from_secs(1),
    )
    .await;
    assert_eq!(mixed["status"], "degraded");
    assert_eq!(mixed["summary"], expected);
    assert!(mixed["detail"]
        .as_str()
        .unwrap()
        .contains("credential listing unavailable"));
}

async fn mixed_fault_reply() -> Value {
    let credentials = BrocaCredentials::default();
    credentials.catalog_trust.restore(true);
    let settings = [
        Problem::Withheld {
            reason: "settings delivery postponed".into(),
        },
        Problem::Rejected {
            reason: "example setting rejected".into(),
            file: "example.jsonc".into(),
        },
    ];
    health_check(
        &Arc::new(Mutex::new(credentials)),
        &Arc::new(Mutex::new(QuotaCache::default())),
        None,
        settings.iter().map(Problem::while_serving).collect(),
    )
    .await
}

fn mixed_fault_legacy_reply(consumer_declarations: Value) -> Value {
    json!({
        "op": "health.check",
        "status": "degraded",
        "summary": "AI Model Routing keeps working with the settings it has because the CortexKit service doesn't give it newer ones; to see why, run `ck config status`.",
        "detail": "broca reachability unknown: credential listing unavailable; routing pricing not ready: awaiting first billing-plane load; model list withdrawn: routing is refusing new requests; routing keeps its last settings, because the CortexKit service doesn't deliver newer ones: settings delivery postponed. `ck config status` shows more; routing can't use the changed settings and keeps the last good ones: example setting rejected. Correct them in example.jsonc",
        "metrics": {
            "serving": true,
            "pricingReady": false,
            "brocaReachability": {
                "activeCredentials": 0, "unmappedCredentials": 0, "unmappedCredentialIds": [],
                "unreadableCredentials": 0, "lastReachedAtMs": null, "lastError": null,
                "view": null,
            },
            "fusiformCatalog": {
                "reach": "never-reached", "lastError": null, "unservedRoutes": [],
                "trust": {"state": "withdrawn", "refusing": true},
            },
            "quota": {
                "available": false, "refreshedAtMs": 0, "ageMs": null,
                "staleAfterMs": 900_000, "stale": false, "lastError": null,
                "consumer": {
                    "attached": false, "lag": null, "ackPending": null, "lastError": null,
                    "routeFacts": {
                        "filtersReady": false, "applied": 0, "duplicate": 0, "publishers": {},
                        "ackWaitMs": null, "lastDeliveryAtMs": null, "lastAckAtMs": null,
                        "deliveredSequence": null, "refused": 0, "retries": 0,
                    },
                },
            },
            "consumerDeclarations": consumer_declarations,
        },
    })
}

#[tokio::test]
async fn old_health_reader_keeps_the_entire_mixed_fault_report() {
    let reply = mixed_fault_reply().await;
    let old: ModuleControlResponse = serde_json::from_value(reply.clone()).unwrap();
    let legacy = serde_json::to_value(old).unwrap();
    // Declarations are process-global, so another case may be populating them.
    assert!(reply["metrics"]["consumerDeclarations"]["issues"].is_array());
    assert!(reply["metrics"]["consumerDeclarations"]["conflicts"].is_object());
    assert_eq!(
        legacy,
        mixed_fault_legacy_reply(reply["metrics"]["consumerDeclarations"].clone())
    );
}

#[track_caller]
pub(crate) fn assert_paired(label: &str, reply: &Value, expected: &str) {
    crate::causes::coverage_tests::record_document(reply);
    let mut before = reply.clone();
    let array = before
        .as_object_mut()
        .unwrap()
        .remove("causes")
        .expect(label);
    assert_eq!(array.to_string(), expected, "{label}");
    let after: HealthAnswer = serde_json::from_value(reply.clone()).unwrap();
    let entries = after.causes().expect(label);
    assert_eq!(serde_json::to_string(entries).unwrap(), expected, "{label}");
    let store_list = cortexkit_causes::CauseList::parse(
        striatum_store::SqliteRouteStateStore::shared_causes_json_for_test(),
    )
    .unwrap();
    for cause in entries.iter() {
        cause.check().unwrap();
        assert!(cause.started.is_none(), "{label}: {cause:?}");
        if cause.module.as_deref() == Some("cortexkit-store") {
            store_list.allows(cause).unwrap();
        } else {
            assert!(cause.module.is_none(), "{label}: {cause:?}");
            crate::causes::registered_list().allows(cause).unwrap();
        }
    }
    let old: ModuleControlResponse = serde_json::from_value(reply.clone()).unwrap();
    assert_eq!(old.health_report().as_ref(), Some(after.report()));
    assert_eq!(serde_json::to_value(old).unwrap(), before);
    println!("sample {label} before={before} after={reply}");
}

#[tokio::test]
async fn mixed_fault_health_reply_carries_every_cause_in_priority_then_insertion_order() {
    assert_paired(
        "mixed-health",
        &mixed_fault_reply().await,
        concat!(
            r#"[{"code":"settings_not_delivered","group":"connection","values":{"previous":"kept"}},"#,
            r#"{"code":"settings_invalid","group":"settings","values":{"previous":"kept"}},"#,
            r#"{"code":"catalog_withdrawn","group":"wait"},"#,
            r#"{"code":"logins_loading","group":"wait"},"#,
            r#"{"code":"prices_pending","group":"wait"}]"#,
        ),
    );
}

#[test]
fn health_cause_limits_accept_exact_size_or_omit_the_whole_array() {
    use cortexkit_causes::Value as Fact;

    let complete = crate::causes::health::complete;
    let entries = |count| (0..count).map(|i| Some(Cause::new(format!("test_{i}"), "other")));
    assert_eq!(complete(entries(8)).unwrap().len(), 8);
    assert!(complete(entries(9)).is_none());

    let large = || {
        (0..8)
            .map(|i| {
                Cause::new(format!("test_{i}"), "other")
                    .with_value("first", Fact::quote("é".repeat(100)))
                    .with_value("second", Fact::quote("é".repeat(100)))
                    .with_value("third", Fact::quote("a"))
            })
            .collect::<Vec<_>>()
    };
    // Measure the whole array independently, including brackets, commas and
    // UTF-8 bytes rather than the number of characters in the quotes.
    let exact = large();
    let small_delta = 4096 - serde_json::to_vec(&exact).unwrap().len();
    for (delta, accepted) in [(0, true), (1, false)] {
        let mut entries = large();
        entries[0] = entries[0]
            .clone()
            .with_value("third", Fact::quote("a".repeat(1 + small_delta + delta)));
        assert_eq!(serde_json::to_vec(&entries).unwrap().len(), 4096 + delta);
        assert_eq!(
            crate::causes::health::complete(entries.into_iter().map(Some)).is_some(),
            accepted
        );
    }
}

#[test]
fn health_deduplicates_before_counting_but_keeps_distinct_values() {
    use cortexkit_causes::Value as Fact;

    let first = Cause::new("fixture", "other").with_value("count", Fact::count(1));
    let second = Cause::new("fixture", "other").with_value("count", Fact::count(2));
    let duplicate = first.clone().with_module(crate::DEFAULT_MODULE_ID);
    let entries = std::iter::once(first.clone())
        .chain(std::iter::repeat_n(duplicate, 8))
        .chain(std::iter::once(second.clone()));
    let causes = crate::causes::health::complete(entries.map(Some)).unwrap();
    assert_eq!(&causes[..], &[first, second]);
    let known = Cause::new("fixture", "other");
    assert!(crate::causes::health::complete([Some(known), None]).is_none());
}

#[tokio::test]
async fn catalog_health_causes_use_the_same_verdict_as_requests() {
    use crate::catalog_trust::{page_finding, tests::sample, CatalogTrust, Finding};

    let credentials = crate::tests::mapped_broca_credentials("example");
    let quota = Default::default();
    let scratch = cortexkit_test_support::ScratchDir::new("health-catalog");
    let trust = CatalogTrust::in_test_folder(scratch.path());
    {
        let mut credentials = credentials.lock().unwrap();
        credentials.catalog_trust = trust.clone();
        credentials.stamp_trust(Some("fixture-id"));
    }
    assert_eq!(page_finding(&credentials).await, Finding::Unanswered);
    assert_paired(
        "health-catalog-unreachable",
        &health_check(&credentials, &quota, None, Vec::new()).await,
        r#"[{"code":"catalog_unreachable","group":"connection"}]"#,
    );
    for (bytes, label, expected) in [
        (
            b"not a trust record".as_slice(),
            "health-catalog-unreadable",
            r#"[{"code":"catalog_unreadable","group":"defect"}]"#,
        ),
        (
            sample!("verified-file"),
            "health-catalog-reloading",
            r#"[{"code":"catalog_reloading","group":"wait"}]"#,
        ),
        (
            sample!("first-release-pending-file"),
            "health-catalog-pending",
            r#"[{"code":"catalog_not_confirmed","group":"wait"}]"#,
        ),
    ] {
        trust.put(Some(bytes));
        let health = health_check(&credentials, &quota, None, Vec::new()).await;
        assert_eq!(
            health["metrics"]["fusiformCatalog"]["trust"]["refusing"],
            true
        );
        assert_paired(label, &health, expected);
    }
}

#[tokio::test]
async fn login_health_distinguishes_unreadable_missing_and_stale_lists() {
    use cortexkit_claustrum_client::ScopedCredentialListing;

    const NOW: u64 = 1_800_000_000_000;
    let _clock = crate::InjectedClock::set(NOW);
    let credentials = crate::tests::mapped_broca_credentials("example");
    let quota = Default::default();
    let rows = credentials.lock().unwrap().listed_credentials().to_vec();
    let publish = |view: &str, at, unmapped, unreadable| {
        let mut rows = rows.clone();
        if unmapped {
            rows[0].provider_ids.clear();
            rows[0].serves.clear();
        }
        credentials.lock().unwrap().apply_listing(
            &ScopedCredentialListing {
                view: view.into(),
                credentials: rows,
                undecodable_credentials: if unreadable {
                    vec!["skipped-row".into()]
                } else {
                    vec![]
                },
                ..Default::default()
            },
            at,
        );
    };
    publish("has-unreadable", NOW, false, true);
    assert_paired(
        "health-logins-unreadable",
        &health_check(&credentials, &quota, None, Vec::new()).await,
        r#"[{"code":"logins_unreadable","group":"defect"}]"#,
    );
    publish("has-unmapped", NOW, true, false);
    assert_paired(
        "health-logins-missing",
        &health_check(&credentials, &quota, None, Vec::new()).await,
        r#"[{"code":"logins_missing","group":"sign_in"}]"#,
    );
    let settings = Problem::Withheld {
        reason: "settings delivery postponed".into(),
    };
    let check = || health_check(&credentials, &quota, None, vec![settings.while_serving()]);
    publish("usable", NOW - 16 * 60_000, false, false);
    let usable = check().await;
    assert_eq!(usable["status"], "degraded");
    assert!(usable["detail"]
        .as_str()
        .unwrap()
        .contains("credential listing stale (over 15 minutes)"));
    assert_paired(
        "health-logins-refresh-delayed",
        &usable,
        r#"[{"code":"settings_not_delivered","group":"connection","values":{"previous":"kept"}},{"code":"logins_refresh_delayed","group":"connection"}]"#,
    );
    publish("unusable", NOW - 24 * 60 * 60_000, false, false);
    let unusable = check().await;
    assert_eq!(unusable["summary"], usable["summary"]);
    assert_eq!(unusable["detail"], usable["detail"]);
    assert_paired(
        "health-logins-too-old-to-use",
        &unusable,
        r#"[{"code":"settings_not_delivered","group":"connection","values":{"previous":"kept"}},{"code":"logins_stale","group":"connection"}]"#,
    );
}

const BOTH_CHAT_GRANTS_WITHHELD: &str = concat!(
    r#"[{"code":"keys_withheld","group":"permission","values":{"category":"llm-provider"}},"#,
    r#"{"code":"keys_withheld","group":"permission","values":{"category":"llm-gateway"}}]"#,
);

fn media_only_listing() -> cortexkit_claustrum_client::ScopedCredentialListing {
    use cortexkit_claustrum_client::{ListedCredential, ScopedCredentialListing};

    ScopedCredentialListing {
        view: "media-only".into(),
        credentials: vec![ListedCredential {
            id: "apikey:example:media".into(),
            categories: vec!["media-provider".into()],
            credential_type: "apikey".into(),
            provider_ids: vec!["example".into()],
            state: "active".into(),
            ..Default::default()
        }],
        grant_tuples: crate::broca_credentials::every_permission()
            .into_iter()
            .filter(|grant| grant.selector == "media-provider")
            .collect(),
        ..Default::default()
    }
}

#[tokio::test]
async fn login_health_requires_a_complete_view_before_advising_sign_in() {
    const NOW: u64 = 1_800_000_000_000;
    const MISSING: &str = r#"[{"code":"logins_missing","group":"sign_in"}]"#;
    const GATEWAY_WITHHELD: &str =
        r#"[{"code":"keys_withheld","group":"permission","values":{"category":"llm-gateway"}}]"#;
    let _clock = crate::InjectedClock::set(NOW);
    let credentials = crate::tests::mapped_broca_credentials("example");
    let quota = Default::default();
    let mut listing = media_only_listing();
    let all = crate::broca_credentials::every_permission();
    for (label, missing, unreadable_grant, failed_read, expected) in [
        (
            "both-chat-grants-withheld",
            &["llm-provider", "llm-gateway"][..],
            false,
            false,
            Some(BOTH_CHAT_GRANTS_WITHHELD),
        ),
        (
            "gateway-grant-withheld",
            &["llm-gateway"][..],
            false,
            false,
            Some(GATEWAY_WITHHELD),
        ),
        (
            "unreadable-chat-grant",
            &["llm-gateway"][..],
            true,
            false,
            None,
        ),
        ("grants-restored", &[][..], false, false, Some(MISSING)),
        ("failed-vault-read", &[][..], false, true, None),
        ("vault-read-restored", &[][..], false, false, Some(MISSING)),
    ] {
        listing.grant_tuples = all
            .iter()
            .filter(|grant| !missing.contains(&grant.selector.as_str()))
            .cloned()
            .collect();
        listing.undecodable_grants = unreadable_grant
            .then(|| "skipped-grant".into())
            .into_iter()
            .collect();
        {
            let mut cache = credentials.lock().unwrap();
            cache.apply_listing(&listing, NOW);
            if failed_read {
                cache.note_failure("test vault unreachable");
            }
        }
        let report = health_check(&credentials, &quota, None, Vec::new()).await;
        assert_eq!(report["status"], "degraded", "{label}");
        assert_eq!(
            report["detail"], "broca reachability unknown: no credentials map to catalog providers",
            "{label}"
        );
        assert_eq!(
            report["summary"],
            "AI Model Routing finds no login for an AI provider in the Credential Vault that it can use; if this stays, sign in with `ck auth login`.",
            "{label}"
        );
        if let Some(expected) = expected {
            assert_paired(label, &report, expected);
        } else {
            assert!(report.get("causes").is_none(), "{label}: {report}");
        }
    }

    credentials.lock().unwrap().reread_listing();
    let incomplete = health_check(&credentials, &quota, None, Vec::new()).await;
    assert_eq!(incomplete["status"], "degraded");
    assert!(incomplete.get("causes").is_none(), "{incomplete}");

    listing.view = "fresh-empty".into();
    listing.credentials.clear();
    credentials.lock().unwrap().apply_listing(&listing, NOW);
    let empty = health_check(&credentials, &quota, None, Vec::new()).await;
    assert_eq!(empty["status"], "ok");
    assert_eq!(empty["detail"], "no model sign-ins in the vault yet");
    assert!(empty.get("summary").is_none(), "{empty}");
    assert!(empty.get("causes").is_none(), "{empty}");
}

#[tokio::test]
async fn login_health_keeps_both_withheld_causes_or_omits_the_whole_array() {
    use cortexkit_causes::Value as Fact;

    let credentials = crate::tests::mapped_broca_credentials("example");
    credentials
        .lock()
        .unwrap()
        .apply_listing(&media_only_listing(), crate::now_ms());
    let quota = Default::default();
    let check = |entries: Vec<Cause>| {
        let problems = entries
            .into_iter()
            .map(|cause| Concern {
                area: Area::Settings,
                note: "fixture setting not delivered".into(),
                summary: "AI Model Routing keeps its last settings.",
                cause: Some(cause),
            })
            .collect();
        health_check(&credentials, &quota, None, problems)
    };
    let extras = |count| (0..count).map(|i| Cause::new(format!("fixture_{i}"), "other"));
    let withheld: Vec<Value> = serde_json::from_str(BOTH_CHAT_GRANTS_WITHHELD).unwrap();
    let at_count = check(extras(6).collect()).await;
    let accepted = at_count["causes"].as_array().unwrap();
    assert_eq!(accepted.len(), 8);
    assert_eq!(accepted[6..], withheld);
    let over_count = check(extras(7).collect()).await;
    assert!(over_count.get("causes").is_none());

    let large: Vec<_> = extras(6)
        .map(|cause| {
            cause
                .with_value("first", Fact::quote("é".repeat(100)))
                .with_value("second", Fact::quote("é".repeat(100)))
                .with_value("third", Fact::quote("a"))
        })
        .collect();
    let combined = |extras: &[Cause]| {
        extras
            .iter()
            .map(|cause| serde_json::to_value(cause).unwrap())
            .chain(withheld.iter().cloned())
            .collect::<Vec<_>>()
    };
    let needed = 4096 - serde_json::to_vec(&combined(&large)).unwrap().len();
    for delta in [0, 1] {
        let padding = needed + delta;
        let entries: Vec<_> = large
            .iter()
            .cloned()
            .enumerate()
            .map(|(i, cause)| {
                let size = 1 + padding / large.len() + usize::from(i < padding % large.len());
                cause.with_value("third", Fact::quote("a".repeat(size)))
            })
            .collect();
        let expected = combined(&entries);
        assert_eq!(serde_json::to_vec(&expected).unwrap().len(), 4096 + delta);
        let report = check(entries).await;
        if delta == 0 {
            assert_eq!(report["causes"], json!(expected));
        } else {
            assert!(report.get("causes").is_none());
        }
    }
}

#[tokio::test]
async fn unreadable_entries_are_not_proof_that_the_person_needs_to_sign_in() {
    let credentials = crate::tests::mapped_broca_credentials("example");
    credentials.lock().unwrap().apply_listing(
        &cortexkit_claustrum_client::ScopedCredentialListing {
            view: "unreadable".into(),
            undecodable_credentials: vec!["skipped-row".into()],
            ..Default::default()
        },
        crate::now_ms(),
    );
    let health = health_check(&credentials, &Default::default(), None, Vec::new()).await;
    assert_eq!(health["status"], "degraded");
    assert_paired(
        "health-logins-all-unreadable",
        &health,
        r#"[{"code":"logins_unreadable","group":"defect"}]"#,
    );
}

#[tokio::test]
async fn usage_health_causes_distinguish_a_failed_refresh_from_stale_readings() {
    const NOW: u64 = 1_800_000_000_000;
    let _clock = crate::InjectedClock::set(NOW);
    let credentials = crate::tests::mapped_broca_credentials("example");
    let mut cache = QuotaCache {
        source: crate::quota_cache::QuotaSource::for_test(Some(true)),
        ..Default::default()
    };
    crate::quota_cache::record_quota_refresh_failure(&mut cache, "usage.get", "sample failure");
    let quota = Arc::new(Mutex::new(cache));
    assert_paired(
        "health-usage-unreachable",
        &health_check(&credentials, &quota, None, Vec::new()).await,
        r#"[{"code":"usage_unreachable","group":"connection"}]"#,
    );
    quota.lock().unwrap().refreshed_at_ms = NOW - 16 * 60_000;
    assert_paired(
        "health-usage-stale",
        &health_check(&credentials, &quota, None, Vec::new()).await,
        r#"[{"code":"usage_stale","group":"connection"}]"#,
    );
}

#[tokio::test]
async fn health_reports_pending_prices_when_it_can_read_the_billing_state() {
    let credentials = crate::tests::mapped_broca_credentials("example");
    credentials.lock().unwrap().billing_catalog = Default::default();
    let health = health_check(&credentials, &Default::default(), None, Vec::new()).await;
    assert_eq!(health["metrics"]["pricingReady"], false);
    assert_paired(
        "health-prices-pending",
        &health,
        r#"[{"code":"prices_pending","group":"wait"}]"#,
    );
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
        cause: None,
    };
    let full = storage_answers::while_serving(StorageFault::DiskFull, None);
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
    assert!(health.get("causes").is_none(), "{health}");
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
    let only_logins = health_check(&credentials, &Default::default(), None, Vec::new()).await;
    assert!(only_logins["detail"]
        .as_str()
        .unwrap()
        .contains("routing pricing not ready: awaiting first billing-plane load"));
    assert_paired(
        "health-usage-check-failed",
        &usage,
        r#"[{"code":"usage_check_failed","group":"defect"}]"#,
    );
    assert_paired(
        "health-login-and-usage-checks-failed",
        &logins,
        r#"[{"code":"login_check_failed","group":"defect"},{"code":"usage_check_failed","group":"defect"}]"#,
    );
    assert_paired(
        "health-login-check-failed",
        &only_logins,
        r#"[{"code":"login_check_failed","group":"defect"}]"#,
    );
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
