use cortexkit_claustrum_client::ScopedCredentialListing;
use serde_json::json;
use striatum_core::{billing::RouteBilling, FactSource, RouteStateStore};

use super::*;
use crate::routing_v1::{
    account_classes_tests::{setup, NOW, OWNER, RUNNER},
    conformance_tests::{publish_runner_serves, reserved},
    gateway_tests,
    row_details::Disposition,
};

fn candidate(provider: &str, model: &str, quality: Option<f64>) -> Candidate {
    Candidate {
        id: CapacityId::from_parts(provider.to_owned(), model.to_owned()),
        quality,
        display_name: None,
    }
}

fn assert_invalid(error: Refusal, field: &str, reason: &str) {
    assert_eq!(error.code.as_str(), "invalid_request");
    assert_eq!(error.detail["field"], field);
    assert!(error.message.contains(reason), "{}", error.message);
    let response = format!("{} {:?}", error.message, error.detail);
    for private in [
        "private-consumer",
        "private-project",
        "absent:private/model",
    ] {
        assert!(!response.contains(private), "{response}");
    }
}

#[test]
fn query_words_match_identity_and_display_independently() {
    let mut neon = candidate("Studio", "gemini-4-neon", None);
    neon.display_name = Some("Étoile.光 / Mini".into());
    for query in [
        "gemini4neon",
        "gemini - neon",
        "gemini-neon",
        "gemini-neon ÉTOILE光MINI",
        "studiogemini",
        "studIO_gemini.4/neon:ÉTOILE\u{2003}光mini",
    ] {
        assert!(Query::new(query).unwrap().matches(&neon), "{query}");
    }
    assert_eq!(Query::new("gemini - neon").unwrap().0, ["gemini", "neon"]);
    assert_eq!(Query::new("gemini-neon").unwrap().0, ["gemini", "neon"]);
    assert!(!Query::new("neon absent").unwrap().matches(&neon));

    let without_name = candidate("Fixture", "aXb", None);
    assert!(Query::new("a-b").unwrap().matches(&without_name));
    assert!(!Query::new("ab").unwrap().matches(&without_name));
}

#[test]
fn invalid_query_and_limit_have_typed_fields() {
    assert!(Query::new("").unwrap().0.is_empty());
    assert!(Query::new("\t \u{2003}\n").unwrap().0.is_empty());
    assert_invalid(
        Query::new(" -_ ./ :\t").unwrap_err(),
        "query",
        "only separators",
    );
    let mut at_limit = "é".repeat(128);
    assert!(Query::new(&at_limit).is_ok());
    at_limit.push(' ');
    assert_eq!(at_limit.len(), 257);
    assert_invalid(
        Query::new(&at_limit).unwrap_err(),
        "query",
        "256 UTF-8 bytes",
    );

    assert_eq!(page_limit(None).unwrap(), 25);
    assert_eq!(page_limit(Some(1)).unwrap(), 1);
    assert_eq!(page_limit(Some(100)).unwrap(), 100);
    for limit in [0, 101] {
        assert_invalid(
            page_limit(Some(limit)).unwrap_err(),
            "limit",
            "between 1 and 100",
        );
    }
}

fn scripted_base(pin: RouteId<&str>, blocked: bool, at_ms: u64) -> BasePin {
    if blocked {
        let mut refusal = provider_refusal("pin_unavailable", format!("Checked at {at_ms}."));
        refusal
            .detail
            .insert("waiting_for".into(), json!({"when":at_ms}));
        Err(BlockedPin {
            refusal,
            billing: None,
        })
    } else {
        Ok(UsablePin {
            route: pin.to_owned_id(),
            billing: RouteBilling::Free,
            tier: None,
            account_held: false,
        })
    }
}

fn fixture() -> Vec<Candidate> {
    vec![
        candidate("zeta", "MatchAb", Some(30.0)),
        candidate("bravo", "MatchAb/high", Some(50.0)),
        candidate("Alpha", "MatchAb:one", Some(50.0)),
        candidate("alpha", "MatchAb-other", None),
        candidate("bravo", "MatchAbBlocked", Some(9_000.0)),
        candidate("Alpha", "MatchAb:Zero", Some(50.0)),
        candidate("Alpha", "MatchAbBlockedUngraded", None),
    ]
}

fn fixture_page(
    candidates: Vec<Candidate>,
    raw: &str,
    limit: usize,
    token: Option<&str>,
) -> Window {
    let query = Query::new(raw).unwrap();
    let binding = Binding::new("catalog-one", "consumer-one", Some("project-one"), &query);
    page_window(
        candidates,
        &query,
        limit,
        binding,
        token.map(|token| Cursor::decode(token).unwrap()),
        |pin| {
            Ok(scripted_base(
                pin,
                pin.capacity().model().contains("Blocked"),
                1,
            ))
        },
    )
    .unwrap()
}

fn pairs(window: &Window) -> Vec<(&str, &str)> {
    window
        .entries
        .iter()
        .map(|ranked| (ranked.candidate.id.provider(), ranked.candidate.id.model()))
        .collect()
}

#[test]
fn sorted_pages_resume_by_exact_pair_even_when_limit_changes() {
    let first = fixture_page(fixture(), "match-ab", 1, None);
    let cursor = Cursor::decode(first.next_cursor.as_deref().unwrap()).unwrap();
    assert_eq!(
        (cursor.provider.as_str(), cursor.model.as_str()),
        ("Alpha", "MatchAb:Zero")
    );

    let second = fixture_page(fixture(), " MATCH   - Ab ", 4, first.next_cursor.as_deref());
    let third = fixture_page(fixture(), "match:ab", 4, second.next_cursor.as_deref());
    assert!(third.next_cursor.is_none());
    assert_eq!(pairs(&first).len(), 1);
    assert_eq!(pairs(&second).len(), 4);
    assert_eq!(pairs(&third).len(), 2);
    assert_eq!(
        pairs(&first)
            .into_iter()
            .chain(pairs(&second))
            .chain(pairs(&third))
            .collect::<Vec<_>>(),
        [
            ("Alpha", "MatchAb:Zero"),
            ("Alpha", "MatchAb:one"),
            ("bravo", "MatchAb/high"),
            ("zeta", "MatchAb"),
            ("alpha", "MatchAb-other"),
            ("bravo", "MatchAbBlocked"),
            ("Alpha", "MatchAbBlockedUngraded"),
        ]
    );
}

#[test]
fn whitespace_hides_blocked_rows_but_nonempty_queries_do_not() {
    let blank = fixture_page(fixture(), " \t\u{2003}", 100, None);
    assert_eq!(
        pairs(&blank),
        [
            ("Alpha", "MatchAb:Zero"),
            ("Alpha", "MatchAb:one"),
            ("bravo", "MatchAb/high"),
            ("zeta", "MatchAb"),
            ("alpha", "MatchAb-other"),
        ]
    );
    assert!(blank.next_cursor.is_none());
    assert_eq!(
        pairs(&fixture_page(fixture(), "blocked", 100, None)),
        [
            ("bravo", "MatchAbBlocked"),
            ("Alpha", "MatchAbBlockedUngraded"),
        ]
    );
}

#[test]
fn cursor_rejects_malformed_version_request_and_absent_pair_without_echoing_values() {
    let first = fixture_page(fixture(), "a b", 1, None);
    let token = first.next_cursor.as_deref().unwrap();
    for malformed in ["", "not-a-token", "p1.$", "p1.e30"] {
        assert_invalid(
            Cursor::decode(malformed).unwrap_err(),
            "cursor",
            "malformed",
        );
    }

    let resume = |version, consumer, project, raw, token| {
        let query = Query::new(raw).unwrap();
        let binding = Binding::new(version, consumer, project, &query);
        page_window(
            fixture(),
            &query,
            1,
            binding,
            Some(Cursor::decode(token).unwrap()),
            |pin| {
                Ok(scripted_base(
                    pin,
                    pin.capacity().model().contains("Blocked"),
                    1,
                ))
            },
        )
        .unwrap_err()
    };
    assert_invalid(
        resume(
            "catalog-two",
            "consumer-one",
            Some("project-one"),
            "a b",
            token,
        ),
        "cursor",
        "another catalog version",
    );
    assert_invalid(
        resume(
            "catalog-one",
            "private-consumer",
            Some("project-one"),
            "a b",
            token,
        ),
        "cursor",
        "another request",
    );
    assert_invalid(
        resume(
            "catalog-one",
            "consumer-one",
            Some("private-project"),
            "a b",
            token,
        ),
        "cursor",
        "another request",
    );
    assert_invalid(
        resume("catalog-one", "consumer-one", None, "a b", token),
        "cursor",
        "another request",
    );
    assert_invalid(
        resume(
            "catalog-one",
            "consumer-one",
            Some("project-one"),
            "ab",
            token,
        ),
        "cursor",
        "another request",
    );

    let query = Query::new("a b").unwrap();
    let binding = Binding::new("catalog-one", "consumer-one", Some("project-one"), &query);
    let absent_pair = Cursor::encode(
        &binding,
        Cursor::decode(token).unwrap().eligibility,
        CapacityId::from_parts("Alpha", "absent:private/model"),
    )
    .unwrap();
    assert_invalid(
        resume(
            "catalog-one",
            "consumer-one",
            Some("project-one"),
            "a b",
            &absent_pair,
        ),
        "cursor",
        "malformed",
    );
}

#[test]
fn eligibility_binds_order_and_pinnability_but_not_quality_or_diagnostics() {
    let first = fixture_page(fixture(), "matchab", 5, None);
    let token = first.next_cursor.as_deref().unwrap();
    let query = Query::new("matchab").unwrap();
    let resume = |candidates, make_pinnable, at_ms| {
        let binding = Binding::new("catalog-one", "consumer-one", Some("project-one"), &query);
        page_window(
            candidates,
            &query,
            25,
            binding,
            Some(Cursor::decode(token).unwrap()),
            |pin| {
                let model = pin.capacity().model();
                let blocked =
                    model.contains("Blocked") && !(make_pinnable && model == "MatchAbBlocked");
                Ok(scripted_base(pin, blocked, at_ms))
            },
        )
    };

    // The highest-ranked blocked pair stays in place when it becomes usable.
    assert_invalid(
        resume(fixture(), true, 1).unwrap_err(),
        "cursor",
        "changed eligibility",
    );
    let mut reordered = fixture();
    reordered[0].quality = Some(51.0);
    assert_invalid(
        resume(reordered, false, 1).unwrap_err(),
        "cursor",
        "changed eligibility",
    );

    let mut rescored = fixture();
    for row in &mut rescored {
        row.quality = row.quality.map(|score| score + 3.0);
    }
    rescored.reverse();
    let next = resume(rescored, false, 12_345).unwrap();
    assert_eq!(
        pairs(&next),
        [
            ("bravo", "MatchAbBlocked"),
            ("Alpha", "MatchAbBlockedUngraded")
        ]
    );
    assert_eq!(
        next.entries[0].base.as_ref().unwrap_err().refusal.detail["waiting_for"]["when"],
        12_345
    );
    assert!(next.next_cursor.is_none());
}

#[test]
fn cursor_distinguishes_pairs_with_identical_legacy_spelling() {
    let mut exact = vec![
        candidate("ac/me", "Ab:high", Some(1.0)),
        candidate("ac", "me/Ab:high", Some(1.0)),
    ];
    assert_eq!(
        exact[0].id.legacy_capacity_key(),
        exact[1].id.legacy_capacity_key()
    );
    let first = fixture_page(exact.clone(), "acmeabhigh", 1, None);
    assert_eq!(pairs(&first), [("ac", "me/Ab:high")]);
    exact.reverse();
    let second = fixture_page(exact, "acmeabhigh", 1, first.next_cursor.as_deref());
    assert_eq!(pairs(&second), [("ac/me", "Ab:high")]);
    assert!(second.next_cursor.is_none());
}

#[test]
fn each_matching_pair_is_trialed_but_only_the_page_is_projected() {
    let query = Query::new("match").unwrap();
    let binding = Binding::new("catalog-one", "consumer-one", None, &query);
    let mut candidates = fixture();
    candidates.push(candidate("different", "unrelated", Some(100_000.0)));
    let mut bases = Vec::new();
    let window = page_window(candidates, &query, 1, binding, None, |pin| {
        assert_eq!(pin.variant(), None);
        bases.push(pin.capacity().to_owned_id());
        Ok(scripted_base(
            pin,
            pin.capacity().model().contains("Blocked"),
            1,
        ))
    })
    .unwrap();
    assert_eq!(bases.len(), 7);
    assert_eq!(
        bases
            .iter()
            .collect::<std::collections::BTreeSet<_>>()
            .len(),
        7
    );

    let mut projected = Vec::new();
    let page = window
        .project(|candidate, base| {
            projected.push(candidate.id.clone());
            Ok(Row {
                id: candidate.id.clone(),
                display_name: candidate.display_name.clone(),
                disposition: Disposition::Usable {
                    billing: base.unwrap().billing,
                    variants: Vec::new(),
                    default_variant: None,
                    service_tiers: Vec::new(),
                },
            })
        })
        .unwrap();
    assert_eq!(
        projected,
        [CapacityId::from_parts(
            "Alpha".into(),
            "MatchAb:Zero".into()
        )]
    );
    assert_eq!(page.rows.len(), 1);
    assert_eq!(page.catalog_version, "catalog-one");
    assert!(page.next_cursor.is_some());
}

#[tokio::test]
async fn search_matches_alias_by_its_catalog_name_and_returns_an_empty_page_for_no_match() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = gateway_tests::fixture();
    crate::account_state::initialize(harness.store()).unwrap();
    let credentials = harness.credentials();
    credentials.lock().unwrap().catalog_snapshot = Some(crate::fusiform_catalog::decode_catalog_get(
        &serde_json::to_vec(&json!({"catalog_version":41,"resolved_at_ms":NOW,"models":{
            "anthropic/claude":{"existence":"present","model.type":"chat","model.name":"Étoile Horizon","capability.tool_call":true}
        }})).unwrap(),
    ).unwrap());
    let quota = Default::default();
    let deps = Deps {
        store: harness.store(),
        quota_cache: &quota,
        broca_credentials: &credentials,
        settings: crate::request_settings::RequestSettings::read(&harness.config_path_for_test()),
    };
    let route = harness.bind(reserved("example-consumer"), None).await;
    let caller = route.caller_for_test();
    let layers = Layers::default();
    let request = |query| Request {
        consumer: "mason",
        query,
        limit: None,
        cursor: None,
    };
    let page = search(request("GW-ACME ÉTOILE"), &caller, &deps, &layers)
        .await
        .unwrap();
    assert_eq!(page.rows.len(), 1);
    assert_eq!(
        page.rows[0].id.as_view(),
        CapacityId::from_parts("anthropic-gw-acme", "claude")
    );
    assert_eq!(page.rows[0].display_name.as_deref(), Some("Étoile Horizon"));
    assert!(matches!(
        page.rows[0].disposition,
        Disposition::Usable {
            billing: RouteBilling::PayPerToken,
            ..
        }
    ));
    assert!(page.next_cursor.is_none());
    assert_eq!(
        page.catalog_version,
        harness.store().catalog_fingerprint().unwrap()
    );

    let empty = search(request("not_a_catalog_match"), &caller, &deps, &layers)
        .await
        .unwrap();
    assert!(empty.rows.is_empty());
    assert!(empty.next_cursor.is_none());
    assert_eq!(empty.catalog_version, page.catalog_version);
}

#[tokio::test]
async fn search_orders_by_the_best_graded_sibling_across_a_page_boundary() {
    let _clock = crate::InjectedClock::set(NOW);
    let provider = "synthetic";
    let (harness, mut credentials) = setup(provider, false);
    let names = ["grade-A", "grade-B", "grade-C", "grade-D"];
    for (model, variant, elo, source) in [
        ("grade-A", None, 100.0, FactSource::Override),
        ("grade-A", Some("high"), 500.0, FactSource::Override),
        ("grade-B", None, 500.0, FactSource::Override),
        ("grade-B", Some("low"), 550.0, FactSource::Unscored),
        ("grade-C", None, 900.0, FactSource::Unscored),
        ("grade-D", None, 300.0, FactSource::Override),
    ] {
        let mut fact = crate::tests::fact(provider, model);
        fact.variant = variant.map(str::to_owned);
        fact.scores.elo = elo;
        harness.store().upsert_fact(&fact, source).unwrap();
    }
    assert!(credentials.apply_listing(
        &ScopedCredentialListing {
            view: "paging-keyless".into(),
            ..Default::default()
        },
        NOW,
    ));
    publish_runner_serves(
        &mut credentials,
        RUNNER,
        &json!({"generation":"keyless", "entries":[
            {"provider":provider,"models":names,"login":"none"}
        ]}),
    );
    harness.set_credentials(credentials);
    crate::account_state::initialize(harness.store()).unwrap();

    let credentials = harness.credentials();
    let quota = Default::default();
    let deps = Deps {
        store: harness.store(),
        quota_cache: &quota,
        broca_credentials: &credentials,
        settings: crate::request_settings::RequestSettings::read(&harness.config_path_for_test()),
    };
    let route = harness.bind(reserved(OWNER), None).await;
    let caller = route.caller_for_test();
    let layers = Layers::default();
    let first = search(
        Request {
            consumer: "mason",
            query: "grade",
            limit: Some(1),
            cursor: None,
        },
        &caller,
        &deps,
        &layers,
    )
    .await
    .unwrap();
    assert_eq!(first.rows.len(), 1);
    assert_eq!(first.rows[0].id.model(), "grade-A");
    let token = first.next_cursor.as_deref().unwrap();
    assert_eq!(
        Cursor::decode(token).unwrap().catalog_version,
        first.catalog_version
    );
    let rest = search(
        Request {
            consumer: "mason",
            query: "grade",
            limit: Some(3),
            cursor: Some(token),
        },
        &caller,
        &deps,
        &layers,
    )
    .await
    .unwrap();
    assert_eq!(
        rest.rows
            .iter()
            .map(|row| row.id.model())
            .collect::<Vec<_>>(),
        ["grade-B", "grade-D", "grade-C"]
    );
    assert!(rest.next_cursor.is_none());
    assert_eq!(rest.catalog_version, first.catalog_version);
}
