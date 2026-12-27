use std::collections::BTreeMap;

use rusqlite::{types::Value, Connection};
use striatum_core::model_facts::{Confidence, ModelScores, ScoreProvenance};
use striatum_core::{select_model_route, FactSource, RouteStateStore};
use striatum_store::{FusiformCatalogCursor, FusiformFactUpdate, OperatorQuality};

use super::{fact, route_input, Rig, CATALOG_LEN};

const GRADED: &str = "anthropic/claude-opus-5";
const UNGRADED: &str = "ollama-cloud/kimi-k3";
const DISCOVERED: &str = "anthropic/catalog-only";
const OVERRIDE: &str = "custom/local";

fn catalog_fact(key: &str) -> FusiformFactUpdate {
    let (provider, model) = key.split_once('/').unwrap();
    FusiformFactUpdate {
        provider_id: provider.into(),
        model_id: model.into(),
        auth_methods: Some(vec!["api_key".into()]),
        login_methods_documented: true,
        present: true,
        context_window: Some(64_000.0),
        max_output_tokens: Some(8192),
        cost_tier: Some(1.0),
        cost_per_mtok_out: Some(4.0),
        input_rate: Some(1.0),
        cache_read_rate: Some(0.1),
        cache_write_rate: Some(1.25),
        reasoning_rate: None,
        supports_vision: Some(true),
        supports_tool_use: Some(true),
        reasoning_efforts: None,
        catalog_efforts: None,
        canonical_id: Some(model.into()),
        upstream_status: None,
        lineage: None,
        model_type: None,
        model_kind: None,
        mode_of: None,
        named_only: false,
    }
}

fn cursor(version: i64) -> FusiformCatalogCursor {
    FusiformCatalogCursor {
        catalog_version: version,
        resolved_at_ms: 100 * version,
        trust_id: None,
    }
}

fn version_104_with_catalog() -> Rig {
    let rig = Rig::new("v104-catalog");
    let store = rig.open_before_builtin_grade_removal();
    store
        .apply_fusiform_catalog(&[GRADED, UNGRADED, DISCOVERED].map(catalog_fact), cursor(1))
        .unwrap();
    let mut local = fact("custom", "local");
    local.notes = Some("local override stays".into());
    store.upsert_fact(&local, FactSource::Override).unwrap();
    // The route-state writer keys updates by structural identity, but version
    // 104 still keys these rows by their rendered route.
    let recorded: (i64, f64) = store
        .with_writer_for_test(|conn| {
            conn.query_row(
                "UPDATE model_route_state SET failure_count=failure_count+1,
                 latency_ema_ms=312.0, updated_at=unixepoch()*1000 WHERE route_key=?1
                 RETURNING failure_count, latency_ema_ms",
                [UNGRADED],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
        })
        .unwrap();
    assert_eq!(recorded, (1, 312.0));
    rig
}

type Rows = BTreeMap<String, BTreeMap<String, Value>>;

// Compare the raw SQL values for every column, including the original text
// bytes rather than reserializing JSON or decoding provenance.
fn rows(conn: &Connection, query: &str) -> Rows {
    let mut stmt = conn.prepare(query).unwrap();
    let columns: Vec<_> = stmt.column_names().into_iter().map(str::to_owned).collect();
    let entries = stmt
        .query_map([], |row| {
            let fields = columns
                .iter()
                .enumerate()
                .map(|(i, name)| Ok((name.clone(), row.get(i)?)))
                .collect::<rusqlite::Result<_>>()?;
            Ok((row.get("route_key")?, fields))
        })
        .unwrap();
    let mut rows = Rows::new();
    for entry in entries {
        let (key, fields) = entry.unwrap();
        assert!(rows.insert(key, fields).is_none(), "duplicate route row");
    }
    rows
}

#[test]
fn fresh_store_has_no_bundled_facts_or_route_state() {
    let rig = Rig::new("fresh-no-builtins");
    let _store = rig.open();
    let sql = Connection::open(rig.db_path()).unwrap();
    let counts: (i64, i64) = sql
        .query_row(
            "SELECT (SELECT COUNT(*) FROM model_facts), (SELECT COUNT(*) FROM model_route_state)",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(counts, (0, 0), "fresh fact and route-state row counts");
}

#[test]
fn upgrade_clears_only_bundled_placements_and_preserves_route_state() {
    let rig = version_104_with_catalog();
    let sql = Connection::open(rig.db_path()).unwrap();
    let facts = "SELECT * FROM model_facts";
    let state = "SELECT * FROM model_route_state";
    let mut expected = rows(&sql, facts);
    let mut before_state = rows(&sql, state);
    assert_eq!(before_state[UNGRADED]["failure_count"], Value::Integer(1));
    assert_ne!(expected[GRADED]["notes"], Value::Null);
    assert_eq!(
        expected[UNGRADED]["source"],
        Value::Text("migration-023".into())
    );
    assert_eq!(expected[OVERRIDE]["source"], Value::Text("override".into()));
    assert_eq!(
        expected[DISCOVERED]["source"],
        Value::Text("unscored".into())
    );
    let unscored = expected[DISCOVERED].clone();
    let mut placements = 0;
    for fields in expected.values_mut() {
        if matches!(&fields["source"], Value::Text(source) if matches!(source.as_str(), "seed" | "migration-023"))
        {
            placements += 1;
            for name in ["source", "scores_json", "confidence"] {
                *fields.get_mut(name).unwrap() = unscored[name].clone();
            }
            *fields.get_mut("notes").unwrap() = Value::Null;
        }
    }
    assert_eq!(placements, CATALOG_LEN);

    // The upgrade adds identity fields to these structural routes. Keep all
    // original columns in the comparison along with the new expected values.
    for fields in before_state.values_mut() {
        let (Value::Text(provider), Value::Text(model)) =
            (&fields["provider_id"], &fields["model_id"])
        else {
            panic!("expected a provider and model for a historical route");
        };
        let variant = match &fields["variant"] {
            Value::Text(variant) => Some(variant),
            Value::Null => None,
            value => panic!("unexpected historical variant: {value:?}"),
        };
        let identity = serde_json::json!([provider, model, variant]).to_string();
        let scope_provider = Value::Text(provider.clone());
        fields.insert("spelling_only".into(), Value::Integer(0));
        fields.insert("identity_key".into(), Value::Text(identity));
        fields.insert("scope_provider".into(), scope_provider);
    }
    drop(sql);
    let _migrated = rig.open();
    // Read column names with a fresh connection so SQLite cannot expose cached
    // pre-upgrade metadata before stepping the statement.
    let sql = Connection::open(rig.db_path()).unwrap();
    assert_eq!(
        rows(&sql, state),
        before_state,
        "all route-state rows stay intact"
    );
    let actual = rows(&sql, facts);
    assert!(
        actual.keys().eq(expected.keys()),
        "upgrade must retain all catalog routes"
    );
    for (key, fields) in expected {
        for (name, value) in fields {
            assert_eq!(actual[&key][&name], value, "{key} {name}");
        }
    }
}

#[test]
fn catalog_grade_admits_only_the_regraded_former_seed_after_upgrade() {
    let rig = version_104_with_catalog();
    let migrated = rig.open();
    let mut updates = [GRADED, UNGRADED].map(catalog_fact);
    updates[0].context_window = Some(96_000.0);
    migrated
        .apply_fusiform_catalog(&updates, cursor(2))
        .unwrap();
    migrated
        .replace_operator_quality(
            true,
            &BTreeMap::from([(
                GRADED.into(),
                OperatorQuality {
                    model: "claude-opus-5".into(),
                    elo: 2001.0,
                    eq: 2002.0,
                },
            )]),
        )
        .unwrap();

    let selection = migrated.get_selection_catalog().unwrap();
    let models = |key| {
        let (provider, model) = key;
        selection
            .facts
            .iter()
            .find(|f| f.provider_id == provider && f.model_id == model)
            .unwrap()
            .clone()
    };
    let graded = models(GRADED.split_once('/').unwrap());
    let ungraded = models(UNGRADED.split_once('/').unwrap());
    assert_eq!(graded.score_provenance, ScoreProvenance::OperatorGrade);
    assert_eq!((graded.scores.elo, graded.scores.eq), (2001.0, 2002.0));
    assert_eq!(graded.context_window, Some(96_000.0));

    let picked = select_model_route(route_input(vec![graded, ungraded.clone()])).unwrap();
    assert_eq!(picked.route_id.legacy_route_key(), GRADED);
    assert!(
        picked
            .rejected
            .iter()
            .any(|r| r.route_id.legacy_route_key() == UNGRADED
                && r.reason == "unscored_awaiting_placement"),
        "the catalog row without a human grade must not be admitted"
    );
    assert_eq!(ungraded.score_provenance, ScoreProvenance::Unscored);
    assert_eq!(ungraded.scores, ModelScores::default());
    assert_eq!(ungraded.confidence, Confidence::Unknown);
}
