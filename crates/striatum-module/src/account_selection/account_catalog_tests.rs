//! One prepared catalog must answer like a catalog copied for each request.

use striatum_core::{FactSource, RouteStateStore};
use striatum_store::PoolWallKind;

use super::*;
use crate::routing_v1::request_cpu_bench as bench;

const NOW: i64 = bench::FIXTURE_NOW as i64;
/// The rows that the fixture's plain providers serve.
const PLAIN: &str = "cpu-provider-0";
const LENDER: &str = "cpu-provider-1";
/// Borrows rows through a provider key.
const POOL: &str = "cpu-pool-0";
/// Borrows rows through a company gateway.
const GATEWAY: &str = "cpu-gateway";
/// Serves an engine that the catalog also lists.
const MEDIA: &str = "cpu-media";
/// Its only catalog row was withdrawn, so its key borrows rows again.
const WITHDRAWN: &str = "cpu-withdrawn";

#[test]
fn a_direct_chat_needs_exactly_one_base_fact_to_claim_a_cooldown() {
    let base = crate::tests::fact("p", "team");
    let mut effort = base.clone();
    effort.variant = Some("small".into());
    let literal = crate::tests::fact("p", "team/small");
    let only = |facts: &[ModelFact]| fact_index::index(facts)["p"]["team"].only_base;
    assert!(only(&[base.clone(), literal]));
    assert!(!only(std::slice::from_ref(&effort)));
    assert!(!only(&[base.clone(), effort.clone()]));
    assert!(!only(&[effort, base]));
}

fn login(id: &str, provider: &str, serves: &str, category: &str) -> ListedCredential {
    ListedCredential {
        id: id.into(),
        provider_ids: vec![provider.into()],
        serves: vec![serves.into()],
        categories: vec![category.into()],
        state: "active".into(),
        credential_type: "apikey".into(),
        auth_method: Some("apikey".into()),
        ..Default::default()
    }
}

fn relist(
    fixture: &bench::RequestFixture,
    view: &str,
    edit: impl FnOnce(&mut Vec<ListedCredential>),
) {
    let shared = fixture.credentials();
    let mut credentials = shared.lock().unwrap();
    let mut rows = credentials.listed_credentials().to_vec();
    edit(&mut rows);
    credentials.apply_listing(
        &cortexkit_claustrum_client::ScopedCredentialListing {
            view: view.into(),
            credentials: rows,
            ..Default::default()
        },
        bench::FIXTURE_NOW,
    );
}

fn add_row(fixture: &bench::RequestFixture, provider: &str, model: &str) {
    let mut fact = fixture
        .store()
        .get_facts()
        .unwrap()
        .into_iter()
        .find(|fact| fact.provider_id == PLAIN)
        .unwrap();
    fact.provider_id = provider.into();
    fact.model_id = model.into();
    fixture
        .store()
        .upsert_fact(&fact, FactSource::Override)
        .unwrap();
}

/// A store with borrowed rows, names that differ in capitals alone, an engine
/// that is also a catalog row, and withdrawn rows.
fn fixture() -> bench::RequestFixture {
    let fixture = bench::representative_fixture(bench::FixtureCounts {
        subscription_rules: 4,
        exclusion_rules: 4,
        runner_route_rules: 0,
        catalog_facts: 90,
        listed_credentials: 12,
    });
    for (provider, model) in [
        (PLAIN, "Twin-Model"),
        (PLAIN, "twin-model"),
        (MEDIA, "Engine-One"),
        (WITHDRAWN, "model-0"),
    ] {
        add_row(&fixture, provider, model);
    }
    fixture
        .store()
        .with_writer_for_test(|connection| {
            connection.execute(
                "UPDATE model_facts SET fusiform_present=0, source='fusiform'
                 WHERE provider_id=?1 OR (provider_id=?2 AND model_id='model-0')",
                rusqlite::params![WITHDRAWN, LENDER],
            )
        })
        .unwrap();
    relist(&fixture, "aliases-gateway-and-media", |rows| {
        rows.extend([
            login("gateway:company", GATEWAY, LENDER, "llm-gateway"),
            login("apikey:media", MEDIA, MEDIA, "media-provider"),
            login("apikey:withdrawn", WITHDRAWN, LENDER, "llm-provider"),
        ]);
    });
    fixture
}

fn load(fixture: &bench::RequestFixture) -> ClassContext {
    ClassContext::load(
        fixture.store(),
        &fixture.credentials(),
        fixture.operator_config(),
        crate::ACCOUNT_QUOTA.get(),
        NOW,
    )
    .unwrap()
}

/// `context` with a catalog of its own, made the way each request once made it:
/// every row copied, borrowed rows added, and for an engine the model's rows
/// taken out and a neutral one put in their place.
fn with_copied_catalog(
    context: &ClassContext,
    snapshot: &CatalogFactsSnapshot,
    engine: Option<(&str, &str)>,
) -> ClassContext {
    let mut auth: AuthCatalog = snapshot.facts.iter().collect();
    auth.providers = snapshot.providers.clone();
    let mut facts = snapshot.facts.clone();
    let identities: Vec<_> = facts
        .iter()
        .filter(|fact| auth.contains(&fact.provider_id))
        .cloned()
        .collect();
    let targets = context.credentials.catalog_targets(&identities);
    auth.inherit_aliases(&targets);
    striatum_core::score_alias::append_alias_rows(&mut facts, &targets);
    let mut copy = context.clone();
    copy.class_memo = Default::default();
    if let Some((provider, model)) = engine {
        copy.for_engine(provider, model).unwrap();
        let neutral = copy.engine_fact.take().unwrap();
        facts.retain(|fact| fact.provider_id != provider || fact.model_id != model);
        facts.push(ModelFact::clone(&neutral));
    }
    let mut catalog = AccountCatalog::clone(&context.catalog);
    catalog.auth = auth;
    catalog.targets = targets;
    copy.catalog = catalog.with_facts(facts);
    copy
}

/// Everything that an account question can get from the catalog.
fn answers(context: &ClassContext, provider: &str, model: &str) -> String {
    let fact = context.fact_for(provider, model);
    let paid = [false, true];
    let classes = paid.map(|priced| {
        fact.map(|fact| {
            let class = context.class(fact, priced);
            let logins: Vec<_> = class.rows.iter().map(|row| row.id.clone()).collect();
            (class.subscription, logins)
        })
    });
    let rosters =
        paid.map(|priced| context.roster_before_login_conditions(provider, model, priced, false));
    let picks = paid.map(|priced| context.probe(provider, model, priced, false, None, "fixed"));
    let limits = context.catalog_limits_for_account(provider, model, "apikey");
    let spelled = context.catalog_spelling(provider, model);
    format!("{fact:?} {classes:?} {rosters:?} {picks:?} {limits:?} {spelled:?}")
}

/// Each row's name, and names that callers could write instead.
fn names(context: &ClassContext) -> Vec<(String, String)> {
    let rows = context.catalog.facts.iter().flat_map(|fact| {
        [
            fact.model_id.clone(),
            fact.model_id.to_ascii_uppercase(),
            format!(" {} ", fact.model_id),
        ]
        .map(|model| (fact.provider_id.clone(), model))
    });
    rows.chain([
        (PLAIN.into(), "unknown".into()),
        (WITHDRAWN.into(), "unknown".into()),
        ("unknown".into(), "model-0".into()),
        (LENDER.into(), "model-0".into()),
        (MEDIA.into(), "engine-one".into()),
        (MEDIA.into(), "ENGINE-ONE".into()),
        (MEDIA.into(), "Unlisted".into()),
        (MEDIA.into(), "UNLISTED".into()),
    ])
    .collect()
}

fn assert_same_answers(shared: &ClassContext, copied: &ClassContext, case: &str) {
    assert_eq!(
        shared.facts().collect::<Vec<_>>(),
        copied.facts().collect::<Vec<_>>(),
        "{case}"
    );
    for (provider, model) in names(shared) {
        assert_eq!(
            answers(shared, &provider, &model),
            answers(copied, &provider, &model),
            "{case}: {provider}/{model}"
        );
    }
}

#[test]
fn the_shared_catalog_answers_like_one_copied_for_the_request() {
    let _clock = crate::InjectedClock::set(bench::FIXTURE_NOW);
    let fixture = fixture();
    let snapshot = fixture.store().get_facts_with_generation().unwrap();
    let context = load(&fixture);
    // The cases that this fixture is made for are really in it.
    for borrower in [POOL, GATEWAY, WITHDRAWN] {
        assert!(
            context.catalog.targets.contains_key(borrower),
            "{borrower} borrows rows"
        );
    }
    assert!(context.catalog.auth.contains(WITHDRAWN));
    assert!(context.fact_for(LENDER, "model-0").is_none());
    assert_eq!(context.catalog_spelling(PLAIN, "TWIN-MODEL"), "TWIN-MODEL");

    let copied = with_copied_catalog(&context, &snapshot, None);
    assert_eq!(context.catalog.auth, copied.catalog.auth);
    assert_eq!(context.catalog.targets, copied.catalog.targets);
    assert_same_answers(&context, &copied, "catalog models");

    // One context looks at several engines in turn, as a list of engines does.
    // One of them differs from a catalog row in capitals alone.
    let mut media = context.clone();
    for (provider, model) in [
        (MEDIA, "Engine-One"),
        (MEDIA, "engine-one"),
        (MEDIA, "Unlisted"),
        (PLAIN, "model-1"),
    ] {
        media.for_engine(provider, model).unwrap();
        let copied = with_copied_catalog(&context, &snapshot, Some((provider, model)));
        assert_same_answers(&media, &copied, &format!("engine {provider}/{model}"));
    }
    assert!(
        Arc::ptr_eq(&media.catalog, &context.catalog),
        "an engine makes no catalog of its own"
    );
}

#[test]
fn pool_walls_equal_the_key_states_of_the_providers_with_pools() {
    let _clock = crate::InjectedClock::set(bench::FIXTURE_NOW);
    let fixture = fixture();
    let store = fixture.store();
    let key = fixture
        .credentials()
        .lock()
        .unwrap()
        .listed_credentials()
        .iter()
        .find(|row| row.provider_ids.iter().any(|id| id == POOL))
        .unwrap()
        .id
        .clone();
    for (provider, credential, kind, minutes) in [
        (POOL, key.as_str(), PoolWallKind::RateLimited, 1),
        (GATEWAY, "gateway:company", PoolWallKind::Billing, 30),
        (MEDIA, "apikey:media", PoolWallKind::RateLimited, 5),
        // Not a pool: this provider has catalog rows and no media key.
        (PLAIN, key.as_str(), PoolWallKind::RateLimited, 5),
    ] {
        store
            .pool_wall(
                provider,
                credential,
                kind,
                NOW + minutes * 60_000,
                "refused",
                NOW,
            )
            .unwrap();
    }
    for later in [0, 2, 10, 120] {
        let now = NOW + later * 60_000;
        let _clock = crate::InjectedClock::set(now as u64);
        let mut expected = BTreeSet::new();
        for provider in [POOL, GATEWAY, WITHDRAWN, MEDIA] {
            for (credential, state) in store.pool_key_states(provider, now).unwrap() {
                if state.walled_until_ms.is_some_and(|until| until > now)
                    || state.cooldown_until_ms.is_some_and(|until| until > now)
                {
                    expected.insert((provider.to_owned(), credential));
                }
            }
        }
        if later == 0 {
            assert_eq!(expected.len(), 3);
        }
        let context = ClassContext::load(
            store,
            &fixture.credentials(),
            fixture.operator_config(),
            crate::ACCOUNT_QUOTA.get(),
            now,
        )
        .unwrap();
        assert_eq!(context.pool_walls, expected, "{later} minutes later");
    }
}

/// Needs a process of its own, as nextest gives every test. A process keeps only
/// one newest catalog, so a test beside this one could put another in its place.
#[test]
fn every_change_of_the_catalog_or_the_logins_shows_in_the_next_request() {
    let _clock = crate::InjectedClock::set(bench::FIXTURE_NOW);
    let fixture = fixture();
    let logins = |context: &ClassContext, provider: &str, model: &str| -> Vec<String> {
        let fact = context.fact_for(provider, model).unwrap();
        let class = context.class(fact, true);
        class.rows.iter().map(|row| row.id.clone()).collect()
    };
    let first = load(&fixture);
    assert!(Arc::ptr_eq(&first.catalog, &load(&fixture).catalog));

    // A new login for a provider that had none.
    relist(&fixture, "one-more", |rows| {
        rows.push(login("apikey:new", "cpu-new", LENDER, "llm-provider"));
    });
    let added = load(&fixture);
    assert!(first.fact_for("cpu-new", "model-1").is_none());
    assert_eq!(logins(&added, "cpu-new", "model-1"), ["apikey:new"]);

    // The only login of a provider that borrows rows goes, and its rows with it.
    relist(&fixture, "one-less", |rows| {
        rows.retain(|row| row.id != "gateway:company");
    });
    let removed = load(&fixture);
    assert!(added.fact_for(GATEWAY, "model-1").is_some());
    assert!(removed.fact_for(GATEWAY, "model-1").is_none());

    // A new model of the catalog, with the same logins.
    add_row(&fixture, LENDER, "brand-new");
    let grown = load(&fixture);
    assert!(removed.fact_for(LENDER, "brand-new").is_none());
    assert_eq!(logins(&grown, "cpu-new", "brand-new"), ["apikey:new"]);

    // A changed grade.
    fixture
        .store()
        .with_writer_for_test(|connection| {
            connection.execute(
                "UPDATE model_facts SET scores_json=json_set(scores_json,'$.eq',12.5)
                 WHERE provider_id=?1 AND model_id='brand-new'",
                [LENDER],
            )
        })
        .unwrap();
    let graded = load(&fixture);
    for provider in [LENDER, "cpu-new"] {
        let eq =
            |context: &ClassContext| context.fact_for(provider, "brand-new").unwrap().scores.eq;
        assert_ne!(eq(&grown), 12.5, "{provider}");
        assert_eq!(eq(&graded), 12.5, "{provider}");
    }
}

/// Needs a process of its own, as nextest gives every test. The newest catalog
/// and both counts belong to the process, so a test beside this one would change
/// them.
#[tokio::test]
async fn account_requests_between_two_changes_copy_no_catalog_row() {
    let _clock = crate::InjectedClock::set(bench::FIXTURE_NOW);
    let fixture = bench::production_fixture();
    let (reply, body) = fixture.account_request("before").await;
    assert_eq!(reply, subc_protocol::FrameType::Response, "{body}");
    let first = load(&fixture);
    CATALOG_BUILDS.store(0, Ordering::Relaxed);
    striatum_core::model_facts::take_facts_cloned();
    let again = load(&fixture);
    assert_eq!(
        striatum_core::model_facts::take_facts_cloned(),
        0,
        "the context of a request copies no fact"
    );
    assert!(Arc::ptr_eq(&first.catalog, &again.catalog));

    let (reply, body) = fixture.account_request("after").await;
    assert_eq!(reply, subc_protocol::FrameType::Response, "{body}");
    assert_eq!(
        striatum_core::model_facts::take_facts_cloned(),
        0,
        "a plain account request copies no fact"
    );
    assert_eq!(CATALOG_BUILDS.load(Ordering::Relaxed), 0);
}
