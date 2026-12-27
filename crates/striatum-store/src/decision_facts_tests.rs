use serde_json::json;
use striatum_core::DecisionInput;

use super::*;
use crate::SelectionWrite;

struct Rig {
    _scratch: cortexkit_test_support::ScratchDir,
    store: SqliteRouteStateStore,
}

fn descriptor(scratch: &cortexkit_test_support::ScratchDir) -> crate::StorageDescriptor {
    crate::dev_descriptor(
        "decision-facts",
        scratch.path().join("store.db").to_string_lossy(),
    )
}

fn rig(label: &str) -> Rig {
    let scratch = cortexkit_test_support::ScratchDir::new(label);
    let store = SqliteRouteStateStore::open(&descriptor(&scratch)).unwrap();
    Rig {
        _scratch: scratch,
        store,
    }
}

fn binding(id: &str) -> V1Decision {
    V1Decision {
        decision_id: id.into(),
        principal: "reserved:example-consumer".into(),
        consumer: "example.build".into(),
        allowed_account_class: AllowedAccountClass::NotPayPerToken,
        project_id: Some("project-one".into()),
        provider: "example".into(),
        model: "model-a".into(),
        variant: None,
        runner_module: "runner-one".into(),
        affinity: None,
        created_at_ms: 1,
        expires_at_ms: 2,
    }
}

fn facts() -> DecisionFacts {
    DecisionFacts {
        kind: DecisionKind::Model,
        chosen_by: ChosenBy::Request,
        service_tier: Some(BoundServiceTier {
            tier: "fast".into(),
            logins: vec!["oauth:example:first".into(), "oauth:example:second".into()],
        }),
        login_not_required: true,
        respects_keep_free: false,
        project_nonpayable: false,
        hold_wait_max_s: Some(120),
        estimated_task_usd: Some(0.25),
        task: Some(TaskAttribution {
            task_id: "task-one".into(),
            workload: "example.build".into(),
        }),
    }
}

/// The row an older version recorded for the same selection as [`facts`].
fn ledger_input(id: &str) -> DecisionInput {
    DecisionInput {
        decision_id: Some(id.into()),
        decision_kind: "single".into(),
        consumer: Some("example.build".into()),
        target_agent: "example.build".into(),
        requirements_json: json!({"iq": 50, "login_not_required": true, "hold_wait_max_s": 120})
            .to_string(),
        score_json: "{}".into(),
        rejected_json: "[]".into(),
        explanation_json: Some(
            json!([format!(
                "{NAMED_MODEL_EXPLANATION}example/model-a; hard admission only"
            )])
            .to_string(),
        ),
        ..Default::default()
    }
}

impl Rig {
    fn select(&self, id: &str, facts: &DecisionFacts) -> RouteStateResult<()> {
        self.store.v1_record_selection(&SelectionWrite {
            ledger: &DecisionInput {
                model_chosen_by: Some(facts.chosen_by),
                ..ledger_input(id)
            },
            selected_harness: Some("runner-one"),
            provider_identity: None,
            binding: &V1Decision {
                affinity: Some("affinity-one".into()),
                ..binding(id)
            },
            facts,
            answer_json: "{}",
        })
    }

    fn rows(&self, table: &str) -> i64 {
        self.store
            .with_writer_for_test(|conn| {
                conn.query_row(&format!("SELECT count(*) FROM {table}"), [], |row| {
                    row.get(0)
                })
            })
            .unwrap()
    }
}

#[test]
fn a_binding_keeps_its_facts_without_a_ledger_row() {
    let rig = rig("decision-facts-kept");
    for (id, facts) in [
        ("model", facts()),
        (
            "engine",
            DecisionFacts {
                kind: DecisionKind::Engine {
                    work: Some("transcribe".into()),
                },
                chosen_by: ChosenBy::Routing,
                service_tier: None,
                login_not_required: false,
                respects_keep_free: false,
                project_nonpayable: false,
                hold_wait_max_s: None,
                estimated_task_usd: None,
                task: None,
            },
        ),
        (
            "worker",
            DecisionFacts {
                respects_keep_free: true,
                ..facts()
            },
        ),
    ] {
        rig.select(id, &facts).unwrap();
        rig.store.forget_ledger_row_for_test(id).unwrap();
        assert_eq!(
            rig.store.bound_decision(id).unwrap(),
            Some(BoundDecision {
                binding: V1Decision {
                    affinity: Some("affinity-one".into()),
                    ..binding(id)
                },
                facts,
            })
        );
    }
    assert_eq!(rig.store.bound_decision("no-such-decision").unwrap(), None);
}

/// A selection is one command. If one of its rows can't be written, none is.
#[test]
fn a_selection_leaves_all_of_its_rows_or_none() {
    let rig = rig("decision-facts-one-write");
    let tables = [
        "model_route_decisions",
        "routing_v1_decision",
        "routing_v1_affinity",
    ];
    for table in tables {
        let trigger = format!(
            "CREATE TRIGGER fail_insert BEFORE INSERT ON {table}
             BEGIN SELECT RAISE(ABORT, 'insert failed'); END;"
        );
        rig.store
            .with_writer_for_test(|conn| conn.execute_batch(&trigger))
            .unwrap();
        let error = rig.select("selected", &facts()).unwrap_err();
        assert!(error.text.contains("insert failed"), "{error}");
        for table in tables {
            assert_eq!(rig.rows(table), 0, "{table}");
        }
        rig.store
            .with_writer_for_test(|conn| conn.execute_batch("DROP TRIGGER fail_insert"))
            .unwrap();
    }
    rig.select("selected", &facts()).unwrap();
    for table in tables {
        assert_eq!(rig.rows(table), 1, "{table}");
    }
    let row = rig.store.get_decision_by_id("selected").unwrap().unwrap();
    assert_eq!(row.task_id.as_deref(), Some("task-one"));
    assert_eq!(row.selected_harness.as_deref(), Some("runner-one"));
    // Diagnostics and a version before this one read the level in the ledger.
    let level: (String, String, String) = rig
        .store
        .with_writer_for_test(|conn| {
            conn.query_row(
                "SELECT json_extract(requirements_json,'$.model_chosen_by'),
                        service_tier_chosen, service_tier_accounts_json
                 FROM model_route_decisions",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
        })
        .unwrap();
    assert_eq!(
        level,
        (
            "request".into(),
            "fast".into(),
            r#"["oauth:example:first","oauth:example:second"]"#.into()
        )
    );
}

/// A version after this one may keep more facts. This one has to go on reading
/// the rows it knows after a way back.
#[test]
fn facts_with_members_of_a_later_version_are_still_read() {
    let rig = rig("decision-facts-later-members");
    rig.select("newer", &facts()).unwrap();
    rig.store
        .with_writer_for_test(|conn| {
            conn.execute(
                "UPDATE routing_v1_decision SET facts_json=json_set(facts_json,'$.later',1)",
                [],
            )
        })
        .unwrap();
    assert_eq!(
        rig.store.bound_decision("newer").unwrap().unwrap().facts,
        facts()
    );
}

/// The rows of an older version don't have the member, and a row where it
/// doesn't hold looks the same.
#[test]
fn the_kept_share_is_named_only_where_it_holds() {
    let mut stored = serde_json::to_value(facts()).unwrap();
    assert!(stored.get("respects_keep_free").is_none(), "{stored}");
    let read: DecisionFacts = serde_json::from_value(stored.clone()).unwrap();
    assert!(!read.respects_keep_free);
    stored["respects_keep_free"] = json!(true);
    let read: DecisionFacts = serde_json::from_value(stored).unwrap();
    assert!(read.respects_keep_free);
}

#[test]
fn an_older_binding_has_the_facts_of_its_ledger_row_and_answer() {
    let rig = rig("decision-facts-older");
    let answer = json!({"price": {"estimated_task_usd": 0.25}}).to_string();
    rig.store
        .record_decision_with_task_ref(
            &ledger_input("older"),
            Some("runner-one"),
            None,
            Some("task-one"),
        )
        .unwrap();
    rig.store
        .v1_record_older_selection_for_test(&binding("older"), Some(&answer))
        .unwrap();
    let logins = facts().service_tier.unwrap().logins;
    rig.store
        .record_service_tier("older", "fast", &logins)
        .unwrap();
    assert_eq!(
        rig.store.bound_decision("older").unwrap().unwrap().facts,
        facts()
    );
    // Without a binding the same row still says what it allows.
    let unbound = rig.store.unbound_decision("older").unwrap().unwrap();
    assert_eq!(unbound.consumer, "example.build");
    assert_eq!(
        unbound.facts,
        DecisionFacts {
            estimated_task_usd: None,
            ..facts()
        }
    );

    rig.store.forget_ledger_row_for_test("older").unwrap();
    assert_eq!(
        rig.store.bound_decision("older").unwrap().unwrap().facts,
        DecisionFacts {
            kind: DecisionKind::Model,
            chosen_by: ChosenBy::Routing,
            service_tier: None,
            login_not_required: false,
            respects_keep_free: false,
            project_nonpayable: false,
            hold_wait_max_s: None,
            estimated_task_usd: Some(0.25),
            task: None,
        }
    );
    assert_eq!(rig.store.unbound_decision("older").unwrap(), None);
}

/// The answer names the level but not the logins that may serve it.
#[test]
fn an_older_binding_without_a_ledger_row_keeps_the_level_of_its_answer() {
    let rig = rig("decision-facts-older-level");
    for tier in ["standard", "fast"] {
        rig.store
            .v1_record_older_selection_for_test(
                &binding(tier),
                Some(&json!({"service_tier_chosen": tier}).to_string()),
            )
            .unwrap();
        assert_eq!(
            rig.store.decision_service_tier(tier).unwrap(),
            Some((tier.into(), Vec::new()))
        );
    }
}

/// A run can outlive the ledger row and the answer that an older binding's
/// facts are read from. The copy that a move makes has to have them itself.
#[test]
fn a_move_writes_the_facts_of_an_older_binding_into_its_copy() {
    let rig = rig("decision-facts-older-move");
    let answer = json!({"price": {"estimated_task_usd": 0.25}}).to_string();
    rig.store
        .record_decision_with_task_ref(
            &ledger_input("older"),
            Some("runner-one"),
            None,
            Some("task-one"),
        )
        .unwrap();
    rig.store
        .v1_record_older_selection_for_test(&binding("older"), Some(&answer))
        .unwrap();
    let logins = facts().service_tier.unwrap().logins;
    rig.store
        .record_service_tier("older", "fast", &logins)
        .unwrap();
    let older = rig.store.bound_decision("older").unwrap().unwrap().facts;
    rig.store
        .account_transaction(|tx| tx.link_continued_decision("older", "moved", 50, 60, &older))
        .unwrap();
    for id in ["older", "moved"] {
        rig.store.forget_ledger_row_for_test(id).unwrap();
    }
    assert_eq!(
        rig.store.bound_decision("moved").unwrap().unwrap().facts,
        facts()
    );
}

#[test]
fn a_project_payment_limit_is_additive_and_survives_moves_and_reload() {
    let ordinary = serde_json::to_value(facts()).unwrap();
    assert!(ordinary.get("project_nonpayable").is_none());
    assert!(
        !serde_json::from_value::<DecisionFacts>(ordinary)
            .unwrap()
            .project_nonpayable
    );

    let rig = rig("decision-facts-project-limit");
    let restricted = DecisionFacts {
        project_nonpayable: true,
        ..facts()
    };
    assert_eq!(
        serde_json::to_value(&restricted).unwrap()["project_nonpayable"],
        true
    );
    rig.select("restricted", &restricted).unwrap();
    rig.store.forget_ledger_row_for_test("restricted").unwrap();
    let read = rig
        .store
        .bound_decision("restricted")
        .unwrap()
        .unwrap()
        .facts;
    rig.store
        .account_transaction(|tx| tx.link_continued_decision("restricted", "moved", 50, 60, &read))
        .unwrap();
    drop(rig.store);
    let store = SqliteRouteStateStore::open(&descriptor(&rig._scratch)).unwrap();
    assert_eq!(
        store.bound_decision("moved").unwrap().unwrap().facts,
        restricted
    );
}

/// Uses the real migration chain, not the test-only open that adds later
/// columns early.
#[test]
fn migration_113_keeps_older_bindings_and_can_be_taken_back() {
    let scratch = cortexkit_test_support::ScratchDir::new("decision-facts-upgrade");
    let descriptor = descriptor(&scratch);
    let before: Vec<_> = crate::route_state_migrations()
        .into_iter()
        .filter(|migration| migration.version <= 112)
        .collect();
    let reversible: Vec<_> = crate::route_state_migrations()
        .into_iter()
        .filter(|migration| migration.version <= 116)
        .collect();
    let columns = |table: &str| -> Vec<String> {
        let raw = rusqlite::Connection::open(scratch.path().join("store.db")).unwrap();
        let mut statement = raw
            .prepare("SELECT name FROM pragma_table_info(?1) ORDER BY cid")
            .unwrap();
        let names = statement.query_map([table], |row| row.get(0)).unwrap();
        names.collect::<rusqlite::Result<_>>().unwrap()
    };
    let old = SqliteRouteStateStore::open_with_migrations(&descriptor, &before).unwrap();
    old.v1_record_decision(&binding("before")).unwrap();
    drop(old);
    let tables = ["routing_v1_decision", "model_route_decisions"];
    let old_columns = tables.map(columns);

    let store = SqliteRouteStateStore::open_with_migrations(&descriptor, &reversible).unwrap();
    assert_eq!(
        store.bound_decision("before").unwrap().unwrap().binding,
        binding("before")
    );
    store
        .v1_record_selection(&SelectionWrite {
            ledger: &ledger_input("after"),
            selected_harness: None,
            provider_identity: None,
            binding: &binding("after"),
            facts: &facts(),
            answer_json: "{}",
        })
        .unwrap();
    drop(store);
    // The ledger gets no column of its own. One behind the compressed scoring
    // detail would make every read of it walk through that detail.
    let [mut bindings, ledger] = old_columns.clone();
    bindings.push("facts_json".into());
    assert_eq!(tables.map(columns), [bindings, ledger]);

    // Take away the column and the records of migrations 113 through 116;
    // version 112 can still open the store with every binding. Migrations 114
    // through 116 only change indexes, but 117 also changes table layout.
    let raw = rusqlite::Connection::open(scratch.path().join("store.db")).unwrap();
    raw.execute_batch("ALTER TABLE routing_v1_decision DROP COLUMN facts_json")
        .unwrap();
    raw.execute(
        "DELETE FROM cortexkit_schema_version WHERE namespace = ?1 AND version > 112",
        [crate::ROUTE_STATE_NAMESPACE],
    )
    .unwrap();
    drop(raw);
    assert_eq!(tables.map(columns), old_columns);
    let back = SqliteRouteStateStore::open_with_migrations(&descriptor, &before).unwrap();
    for id in ["before", "after"] {
        assert_eq!(back.v1_decision(id).unwrap(), Some(binding(id)));
    }
    drop(back);
    // And forward again.
    let again = SqliteRouteStateStore::open(&descriptor).unwrap();
    assert!(again.bound_decision("after").unwrap().is_some());
}
