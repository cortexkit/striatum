use super::*;
use crate::{AccountCommandKind, AccountTx, AdmissionRunEvidenceRows};
use cortexkit_test_support::ScratchDir;

const OLD: i64 = 100;
const CLOSE: i64 = 500;
const NOW: i64 = 9_000_000;
const LIMIT: usize = 100;

fn write<T: Send + 'static>(
    store: &SqliteRouteStateStore,
    keyed: bool,
    command: impl FnMut(&AccountTx<'_>) -> RouteStateResult<T> + Send + 'static,
) -> T {
    if keyed {
        store.account_command(AccountCommandKind::Maintenance, command)
    } else {
        store.account_transaction(command)
    }
    .unwrap()
}

fn values<T: rusqlite::types::FromSql>(store: &SqliteRouteStateStore, sql: &str) -> Vec<T> {
    store
        .store
        .with_read(|conn| {
            conn.prepare(sql)?
                .query_map([], |row| row.get(0))?
                .collect()
        })
        .unwrap()
}

fn evidence(store: &SqliteRouteStateStore) -> AdmissionRunEvidenceRows {
    store.account_read(AdmissionRunEvidenceRows::load).unwrap()
}

fn prune_admissions(store: &SqliteRouteStateStore, keyed: bool, cutoff: i64) -> usize {
    let planned = store.plan_account_admissions(cutoff, LIMIT, NOW).unwrap();
    let all: Vec<i64> = values(store, "SELECT rowid FROM account_admission");
    let pruned = write(store, keyed, move |tx| {
        if keyed {
            // Recheck even the rows the reader did not plan, as a stale plan might name them.
            tx.delete_account_admissions_returning(cutoff, &all, NOW)
        } else {
            tx.prune_account_admissions_returning(cutoff, LIMIT, NOW)
        }
    });
    assert_eq!(
        pruned.iter().map(|row| row.rowid).collect::<Vec<_>>(),
        planned
    );
    pruned.len()
}

fn prune_continuations(store: &SqliteRouteStateStore, keyed: bool, cutoff: i64) -> usize {
    let planned = store.plan_account_continuations(cutoff, LIMIT).unwrap();
    let all: Vec<i64> = values(store, "SELECT rowid FROM account_continue");
    let pruned = write(store, keyed, move |tx| {
        if keyed {
            tx.delete_account_continuations_returning(cutoff, &all)
        } else {
            tx.prune_account_continuations_returning(cutoff, LIMIT)
        }
    });
    assert_eq!(
        pruned.iter().map(|row| row.rowid).collect::<Vec<_>>(),
        planned
    );
    pruned.len()
}

fn prune_observations(store: &SqliteRouteStateStore, keyed: bool, cutoff: i64) -> usize {
    write(store, keyed, move |tx| {
        tx.prune_account_observations_returning(cutoff, LIMIT)
            .map(|rows| rows.len())
    })
}

const ADMISSIONS: &str = "SELECT admission_id FROM account_admission ORDER BY admission_id";
const OBSERVATIONS: &str = "SELECT observation_id FROM account_observation ORDER BY observation_id";
const PIN_INSERT: &str = "INSERT INTO account_pin VALUES
    ('pin-owner','owner','conv','example-provider',1,'example-model','account','key-a','run_frozen',NULL,'decision',1),
    ('pin-other-owner','other-owner','conv','example-provider',1,'example-model','account','key-a','run_frozen',NULL,'decision',1);";

// Old timings, including an expired lease, make a started row eligible under
// the ordinary idle rule. Only rows with evidence should survive the sweep.
const ADMISSION_INSERT: &str = "INSERT INTO account_admission (
    principal, admission_id, run_id, state, finished_at, model_decision_id, account_id,
    request_fingerprint, request_mode, decision_id, conversation_hash, provider, model,
    credential_id, pin_id, pin_generation, charged, request_bytes, request_bytes_estimated,
    committed_at, admission_valid_until, lease_valid_until, reply_json, started_at)
    SELECT principal, id, run, state, finish, model_decision, id, 'req', 'admit',
    'decision', id, 'example-provider', 'example-model', 'key-a', 'pin-'||principal, 1, 0, 0, 0,
    1, 2, 3, '{}', CASE WHEN run IS NOT NULL THEN 2 END FROM fixtures;";

const MARKER_INSERT: &str = "INSERT INTO account_continue (
    principal,selection_id,request_json,answer_json,run_id,admission_id,previous_decision_id,
    decision_id,reservation_id,valid_until_ms,used_at_ms)
    SELECT principal,selection,
      json_object('run_id',run,'admission_id',admission,
        'exhausted',json_object('limit_window','billing_exhausted','account','account-a','credential_id','key-a'),
        'routing_billing',json_object('credential_id','key-a','block_written',json(wrote))),
      '{}',run,admission,previous,decision,reservation,deadline,used FROM fixtures;";

const OBSERVATION_INSERT: &str = "INSERT INTO account_observation (
    observation_id, principal, runner, event_id, kind, admission_id, bound,
    observation_json, effects_json, received_at)
    SELECT id, principal, 'example-runner', 'event-'||id, kind, admission, bound, body, effects, 5 FROM fixtures;";

#[test]
fn split_billing_marker_retention_preserves_late_start_projection() {
    use crate::{BillingContinuationMarker, ContinuationRecord, V1Recorded};

    let scratch = ScratchDir::new("split-billing-retention");
    let desc = crate::dev_descriptor("split-billing", scratch.path().join("db").to_string_lossy());
    let store = SqliteRouteStateStore::open(&desc).unwrap();
    write(&store, true, |tx| {
        tx.conn
            .execute_batch(&format!(
                "{PIN_INSERT}
             WITH fixtures(principal,id,run,state,finish,model_decision) AS (VALUES
                ('owner','source','run','started',NULL,NULL),
                ('owner','offer',NULL,'reserved',NULL,'d-offer'),
                ('owner','late',NULL,'reserved',NULL,NULL))
             {ADMISSION_INSERT}"
            ))
            .map_err(err)?;
        for (selection, block_written, offer) in [
            ("blocked", true, None),
            ("excluded", false, Some(("d-offer", "offer", CLOSE))),
        ] {
            let record = V1Recorded {
                body_json: serde_json::json!({
                    "run_id": "run", "admission_id": "source",
                    "exhausted": {"account": "account-a", "credential_id": "key-a", "limit_window": "billing_exhausted"}
                }).to_string(),
                answer_json: serde_json::json!({"kind": if offer.is_some() { "offer" } else { "hold" }}).to_string(),
            };
            tx.record_continuation(
                "owner",
                selection,
                ContinuationRecord::Billing {
                    record: &record,
                    marker: &BillingContinuationMarker {
                        credential_id: "key-a".into(),
                        block_written,
                    },
                },
                "run",
                "source",
                "d-source",
                offer,
            )?;
        }
        tx.conn.execute_batch(&format!(
            "INSERT INTO account_continue (principal,selection_id,request_json,answer_json,run_id,admission_id,previous_decision_id)
             VALUES ('owner','ordinary','{{}}','{{}}','other-run','gone','d-other');
             WITH fixtures(id,principal,kind,admission,bound,body,effects) AS (VALUES
                ('covered','owner','credential_refused','source',1,
                 '{{\"provider_code\":\"billing_exhausted\",\"run_id\":\"run\",\"credential_id\":\"key-a\"}}','[]'))
             {OBSERVATION_INSERT}"
        )).map_err(err)
    });
    let mut live = evidence(&store);
    assert_eq!(live.billing_continuations.len(), 2);
    assert!(live.billing_refusals.is_empty());

    write(&store, true, |tx| {
        assert!(tx.mark_admission_finished("owner", "source", 10)?);
        tx.finish_continuations("owner", "source", "run", 10, None)?;
        assert!(tx.mark_admission_expired("owner", "late")?);
        Ok(())
    });
    assert_eq!(prune_observations(&store, true, 5), 0);
    assert_eq!(values::<String>(&store, OBSERVATIONS), ["covered"]);

    let planned = store.plan_account_continuations(OLD, 1).unwrap();
    let deleted = write(&store, true, move |tx| {
        tx.delete_account_continuations_returning(OLD, &planned)
    });
    let deleted_selections: Vec<_> = deleted
        .iter()
        .map(|row| row.selection_id.as_str())
        .collect();
    // The live index drops the writer's returned rows. A late start on another
    // admission does not replay reports previously suppressed by a true marker.
    live.billing_continuations
        .retain(|marker| !deleted.iter().any(|row| row.rowid == marker.rowid));
    write(&store, true, |tx| {
        assert!(tx.mark_admission_started("owner", "late", Some("run"), OLD + 1, true)?);
        Ok(())
    });
    drop(store);

    let store = SqliteRouteStateStore::open(&desc).unwrap();
    let mut reopened = evidence(&store);
    live.billing_continuations.sort_by_key(|row| row.rowid);
    reopened.billing_continuations.sort_by_key(|row| row.rowid);
    assert_eq!(reopened, live, "first batch deleted {deleted_selections:?}");
    assert_eq!(deleted_selections, ["ordinary"]);

    let blocked = reopened
        .billing_continuations
        .iter()
        .find(|row| row.selection_id == "blocked")
        .unwrap()
        .rowid;
    write(&store, true, |tx| {
        assert!(tx.mark_admission_finished("owner", "late", OLD + 2)?);
        Ok(())
    });
    assert!(store
        .plan_account_continuations(CLOSE, 1)
        .unwrap()
        .is_empty());
    assert!(write(&store, true, move |tx| {
        // A stale plan cannot delete the block, even once its partner is due.
        tx.delete_account_continuations_returning(CLOSE + 1, &[blocked])
    })
    .is_empty());
    for expected in ["excluded", "blocked"] {
        let planned = store.plan_account_continuations(CLOSE + 1, 1).unwrap();
        assert_eq!(planned.len(), 1);
        let deleted = write(&store, true, move |tx| {
            tx.delete_account_continuations_returning(CLOSE + 1, &planned)
        });
        assert_eq!(deleted.len(), 1);
        assert_eq!(deleted[0].selection_id, expected);
    }
    assert!(store
        .plan_account_continuations(CLOSE + 1, 1)
        .unwrap()
        .is_empty());
    assert!(evidence(&store).billing_continuations.is_empty());
}

#[test]
fn split_billing_marker_retention_ignores_nonmatching_and_invalid_markers() {
    let scratch = ScratchDir::new("split-billing-exact");
    for keyed in [false, true] {
        let desc = crate::dev_descriptor(
            "split-billing-exact",
            scratch.path().join(keyed.to_string()).to_string_lossy(),
        );
        let store = SqliteRouteStateStore::open(&desc).unwrap();
        write(&store, keyed, |tx| {
            tx.conn.execute_batch(&format!(
                "WITH fixtures(principal,selection,run,admission,previous,decision,reservation,deadline,used,wrote) AS (VALUES
                    ('owner','block','run','source','d',NULL,NULL,NULL,NULL,'true'),
                    ('owner','wrong-run','other-run','source','d',NULL,NULL,{CLOSE},NULL,'false'),
                    ('owner','wrong-source','run','other-source','d',NULL,NULL,{CLOSE},NULL,'false'),
                    ('other-owner','wrong-owner','run','source','d',NULL,NULL,{CLOSE},NULL,'false'),
                    ('owner','wrong-key','run','source','d',NULL,NULL,{CLOSE},NULL,'false'),
                    ('owner','wrong-question','run','source','d',NULL,NULL,{CLOSE},NULL,'false'),
                    ('owner','wrong-type','run','source','d',NULL,NULL,{CLOSE},NULL,'false'),
                    ('owner','invalid-json','run','source','d',NULL,NULL,{CLOSE},NULL,'false'),
                    ('owner','invalid-block','run','last-source','d',NULL,NULL,NULL,NULL,'true'),
                    ('owner','valid-exclusion','run','last-source','d',NULL,NULL,{CLOSE},NULL,'false'))
                 {MARKER_INSERT}
                 UPDATE account_continue SET request_json=json_set(request_json,
                   '$.exhausted.credential_id','key-b','$.routing_billing.credential_id','key-b')
                 WHERE selection_id='wrong-key';
                 UPDATE account_continue SET request_json=json_set(request_json, '$.admission_id','other-source')
                 WHERE selection_id='wrong-question';
                 UPDATE account_continue SET request_json=json_set(request_json, '$.routing_billing.block_written',0)
                 WHERE selection_id='wrong-type';
                 UPDATE account_continue SET request_json=substr(request_json,1,length(request_json)-1)
                 WHERE selection_id='invalid-json';
                 UPDATE account_continue SET request_json=json_set(request_json, '$.exhausted.credential_id','key-b')
                 WHERE selection_id='invalid-block';"
            )).map_err(err)
        });
        assert_eq!(prune_continuations(&store, keyed, OLD), 2);
        assert_eq!(
            values::<String>(
                &store,
                "SELECT selection_id FROM account_continue ORDER BY selection_id"
            ),
            [
                "invalid-json",
                "valid-exclusion",
                "wrong-key",
                "wrong-owner",
                "wrong-question",
                "wrong-run",
                "wrong-source",
                "wrong-type"
            ]
        );
    }
}

#[test]
fn run_evidence_retention_keeps_the_open_lineage_and_the_last_close() {
    let scratch = ScratchDir::new("run-evidence-retention-clock");
    for keyed in [false, true] {
        let desc = crate::dev_descriptor(
            "run-clock",
            scratch.path().join(keyed.to_string()).to_string_lossy(),
        );
        let store = SqliteRouteStateStore::open(&desc).unwrap();
        write(&store, keyed, |tx| {
            tx.conn.execute_batch(&format!(
                "{PIN_INSERT}
                 WITH fixtures(principal,id,run,state,finish,model_decision) AS (VALUES
                    ('owner','original','billing-run','finished',4,NULL),
                    ('owner','predecessor','billing-run','finished',5,'d-predecessor'),
                    ('owner','replacement','billing-run','started',NULL,'d-replacement'),
                    ('owner','detached','billing-run','finished',8,NULL),
                    ('owner','last-source','last-source-run','started',NULL,NULL),
                    ('owner','last-target','last-source-run','finished',8,'d-last'),
                    ('owner','sign-in-origin','sign-in-run','finished',9,NULL),
                    ('owner','sign-in-current','sign-in-run','started',NULL,NULL),
                    ('owner','sign-in-tie','sign-in-run','started',NULL,NULL),
                    ('owner','unrelated','another-run','started',NULL,NULL),
                    ('other-owner','other-owner','billing-run','started',NULL,NULL),
                    ('owner','reserved',NULL,'reserved',NULL,NULL))
                 {ADMISSION_INSERT}
                 INSERT INTO account_continue (principal,selection_id,request_json,answer_json,run_id,
                       admission_id,previous_decision_id,decision_id,reservation_id,valid_until_ms,used_at_ms)
                 VALUES ('owner','first','{{}}','{{}}','billing-run','original','d-original',
                         'd-predecessor','predecessor',6,5);
                 WITH fixtures(principal,selection,run,admission,previous,decision,reservation,deadline,used,wrote) AS (VALUES
                    ('owner','move','billing-run','original','d-predecessor','d-replacement','replacement',8,7,'true'),
                    ('owner','last-move','last-source-run','last-source','d-source','d-last','last-target',8,7,'true'),
                    ('owner','hold','billing-run','detached','d-detached',NULL,NULL,NULL,NULL,'false'))
                 {MARKER_INSERT}
                 WITH fixtures(id,principal,kind,admission,bound,body,effects) AS (VALUES
                    ('trusted','owner','signed_out','sign-in-origin',1,
                     '{{\"run_id\":\"sign-in-run\",\"exhausted\":{{\"credential_id\":\"example-key\"}}}}',
                     '[{{\"effect\":\"signed_out_fence\"}}]'),
                    ('advisory','owner','signed_out','sign-in-origin',1,
                     '{{\"run_id\":\"sign-in-run\",\"exhausted\":{{\"credential_id\":\"example-key\"}},\"effect\":\"signed_out_fence\"}}',
                     '[]'),
                    ('bad-json','owner','signed_out','sign-in-origin',1,'not-json','not-json'),
                    ('wrong-principal','other-owner','signed_out','sign-in-origin',1,
                     '{{\"run_id\":\"sign-in-run\",\"exhausted\":{{\"credential_id\":\"example-key\"}}}}',
                     '[{{\"effect\":\"signed_out_fence\"}}]'))
                 {OBSERVATION_INSERT}"
            )).map_err(err)
        });

        assert_eq!(prune_admissions(&store, keyed, OLD), 4);
        assert_eq!(
            values::<String>(&store, ADMISSIONS),
            [
                "detached",
                "last-source",
                "last-target",
                "original",
                "predecessor",
                "replacement",
                "sign-in-current",
                "sign-in-tie"
            ]
        );
        assert_eq!(prune_observations(&store, keyed, OLD), 3);
        assert_eq!(prune_continuations(&store, keyed, OLD), 0);
        drop(store);

        let store = SqliteRouteStateStore::open(&desc).unwrap();
        let loaded = evidence(&store);
        assert_eq!(loaded.billing_continuations.len(), 3);
        assert_eq!(loaded.trusted_signed_out.len(), 1);
        assert_eq!(loaded.trusted_signed_out[0].admission_id, "sign-in-origin");
        write(&store, keyed, |tx| {
            for id in [
                "replacement",
                "last-source",
                "sign-in-current",
                "sign-in-tie",
            ] {
                assert!(tx.mark_admission_finished("owner", id, CLOSE)?);
            }
            Ok(())
        });

        // Production prunes admissions first. Its window can be shorter than
        // the evidence windows, and only one row should carry each final close.
        // The last-source offer's target also stays so its decision is still
        // resolvable while the original admission and its used offer remain.
        while prune_admissions(&store, keyed, NOW) != 0 {}
        assert_eq!(
            values::<String>(&store, ADMISSIONS),
            ["last-source", "last-target", "replacement", "sign-in-tie"]
        );
        assert_eq!(prune_observations(&store, keyed, CLOSE), 0);
        prune_continuations(&store, keyed, CLOSE);
        assert_eq!(evidence(&store).billing_continuations.len(), 3);
        assert_eq!(values::<String>(&store, OBSERVATIONS), ["trusted"]);
        assert_eq!(prune_observations(&store, keyed, CLOSE + 1), 1);
        while prune_continuations(&store, keyed, CLOSE + 1) != 0 {}
        assert!(evidence(&store).billing_continuations.is_empty());
        assert_eq!(prune_admissions(&store, keyed, NOW), 4);
    }
}

#[test]
fn run_evidence_retention_keeps_only_uncovered_bound_billing_reports_on_reopen() {
    let scratch = ScratchDir::new("run-evidence-retention-reports");
    for keyed in [false, true] {
        let desc = crate::dev_descriptor(
            "run-reports",
            scratch.path().join(keyed.to_string()).to_string_lossy(),
        );
        let store = SqliteRouteStateStore::open(&desc).unwrap();
        write(&store, keyed, |tx| {
            tx.conn.execute_batch(&format!(
                "{PIN_INSERT}
                 WITH fixtures(principal,id,run,state,finish,model_decision) AS (VALUES
                    ('owner','covered','run','started',NULL,NULL),
                    ('owner','reported','run','started',NULL,NULL),
                    ('owner','no-answer','no-answer-run','started',NULL,NULL),
                    ('other-owner','covered','run','started',NULL,NULL))
                 {ADMISSION_INSERT}
                 WITH fixtures(principal,selection,run,admission,previous,decision,reservation,deadline,used,wrote) AS (VALUES
                    ('owner','wrote','run','covered','d-original',NULL,NULL,NULL,NULL,'true'),
                    ('owner','retry','run','covered','d-original',NULL,NULL,NULL,NULL,'false'),
                    ('owner','did-not-write','run','reported','d-other',NULL,NULL,NULL,NULL,'false'),
                    ('owner','wrong-run','other-run','reported','d-other',NULL,NULL,NULL,NULL,'true'))
                 {MARKER_INSERT}
                 WITH fixtures(id,principal,kind,admission,bound,body,effects) AS (VALUES
                    ('covered','owner','credential_refused','covered',1,'{{\"provider_code\":\"billing_exhausted\"}}','[]'),
                    ('delayed','owner','credential_refused','reported',1,
                        '{{\"provider_code\":\"billing_exhausted\",\"run_id\":\"run\",\"credential_id\":\"key-a\"}}','[]'),
                    ('other-credential','owner','credential_refused','covered',1,
                        '{{\"provider_code\":\"billing_exhausted\",\"credential_id\":\"key-b\"}}','[]'),
                    ('other-principal','other-owner','credential_refused','covered',1,'{{\"provider_code\":\"billing_exhausted\"}}','[]'),
                    ('unanswered','owner','credential_refused','no-answer',1,'{{\"provider_code\":\"billing_exhausted\"}}','[]'),
                    ('unbound','owner','credential_refused','no-answer',0,'{{\"provider_code\":\"billing_exhausted\"}}','[]'),
                    ('not-billing','owner','credential_refused','reported',1,'{{\"provider_code\":\"other\"}}','[]'),
                    ('mismatched-run','owner','credential_refused','reported',1,
                        '{{\"provider_code\":\"billing_exhausted\",\"run_id\":\"other-run\"}}','[]'))
                 {OBSERVATION_INSERT}"
            )).map_err(err)
        });
        assert_eq!(prune_admissions(&store, keyed, OLD), 0);
        assert_eq!(prune_observations(&store, keyed, OLD), 4);
        let reports = [
            "delayed",
            "other-credential",
            "other-principal",
            "unanswered",
        ];
        assert_eq!(values::<String>(&store, OBSERVATIONS), reports);
        drop(store);

        let store = SqliteRouteStateStore::open(&desc).unwrap();
        let mut reloaded: Vec<_> = evidence(&store)
            .billing_refusals
            .into_iter()
            .map(|report| report.observation_id)
            .collect();
        reloaded.sort();
        assert_eq!(reloaded, reports);
        write(&store, keyed, |tx| {
            for id in ["reported", "no-answer", "covered"] {
                assert!(tx.mark_admission_finished("owner", id, CLOSE)?);
            }
            assert!(tx.mark_admission_finished("other-owner", "covered", CLOSE)?);
            Ok(())
        });
        assert_eq!(prune_observations(&store, keyed, OLD), 4);
        assert!(evidence(&store).billing_refusals.is_empty());
    }
}

#[test]
fn closed_bound_billing_report_survives_admission_first_prune() {
    let scratch = ScratchDir::new("closed-bound-billing-retention");
    for keyed in [false, true] {
        let desc = crate::dev_descriptor(
            "closed-bound-billing",
            scratch.path().join(keyed.to_string()).to_string_lossy(),
        );
        let store = SqliteRouteStateStore::open(&desc).unwrap();
        write(&store, keyed, |tx| {
            tx.conn.execute_batch(&format!(
                "{PIN_INSERT}
                 WITH fixtures(principal,id,run,state,finish,model_decision) AS (VALUES
                    ('owner','reported','run','finished',4,NULL),
                    ('owner','replacement','run','started',NULL,NULL),
                    ('owner','covered','run','finished',4,NULL),
                    ('owner','moved','run','finished',4,NULL),
                    ('owner','no-marker','run','finished',4,NULL),
                    ('owner','unbound','run','finished',4,NULL),
                    ('other-owner','reported','run','finished',4,NULL))
                 {ADMISSION_INSERT}
                 WITH fixtures(principal,selection,run,admission,previous,decision,reservation,deadline,used,wrote) AS (VALUES
                    ('owner','did-not-write','run','reported','d-first',NULL,NULL,NULL,NULL,'false'),
                    ('owner','covered-false','run','covered','d-second',NULL,NULL,NULL,NULL,'false'),
                    ('owner','covered-true','run','covered','d-second',NULL,NULL,NULL,NULL,'true'),
                    ('owner','moved-false','run','moved','d-moved',NULL,NULL,NULL,NULL,'false'),
                    ('owner','moved-true-for-other-key','run','moved','d-moved',NULL,NULL,NULL,NULL,'true'),
                    ('owner','unbound-false','run','unbound','d-third',NULL,NULL,NULL,NULL,'false'))
                 {MARKER_INSERT}
                 UPDATE account_continue SET request_json=json_set(request_json,
                   '$.exhausted.credential_id','key-b','$.routing_billing.credential_id','key-b')
                 WHERE selection_id='moved-false';
                 WITH fixtures(id,principal,kind,admission,bound,body,effects) AS (VALUES
                    ('keep','owner','credential_refused','reported',1,'{{\"provider_code\":\"billing_exhausted\"}}','[]'),
                    ('wrong-credential','owner','credential_refused','reported',1,
                        '{{\"provider_code\":\"billing_exhausted\",\"credential_id\":\"key-b\"}}','[]'),
                    ('wrong-run','owner','credential_refused','reported',1,
                        '{{\"provider_code\":\"billing_exhausted\",\"run_id\":\"other-run\"}}','[]'),
                    ('covered','owner','credential_refused','covered',1,'{{\"provider_code\":\"billing_exhausted\"}}','[]'),
                    ('no-marker','owner','credential_refused','no-marker',1,'{{\"provider_code\":\"billing_exhausted\"}}','[]'),
                    ('unbound','owner','credential_refused','unbound',0,'{{\"provider_code\":\"billing_exhausted\"}}','[]'),
                    ('foreign','other-owner','credential_refused','reported',1,'{{\"provider_code\":\"billing_exhausted\"}}','[]'))
                 {OBSERVATION_INSERT}"
            ))
            .map_err(err)
        });

        assert_eq!(prune_admissions(&store, keyed, OLD), 3);
        assert_eq!(
            values::<String>(&store, ADMISSIONS),
            ["moved", "replacement", "reported", "unbound"]
        );
        assert_eq!(prune_observations(&store, keyed, OLD), 6);
        assert_eq!(values::<String>(&store, OBSERVATIONS), ["keep"]);
        drop(store);

        let store = SqliteRouteStateStore::open(&desc).unwrap();
        let reports = evidence(&store).billing_refusals;
        assert_eq!(reports.len(), 1);
        assert_eq!(reports[0].observation_id, "keep");
        assert_eq!(reports[0].admission_id, "reported");
        write(&store, keyed, |tx| {
            assert!(tx.mark_admission_finished("owner", "replacement", CLOSE)?);
            Ok(())
        });
        assert_eq!(prune_admissions(&store, keyed, NOW), 3);
        assert_eq!(values::<String>(&store, ADMISSIONS), ["replacement"]);
        assert_eq!(prune_observations(&store, keyed, OLD), 1);
        assert!(evidence(&store).billing_refusals.is_empty());
        assert_eq!(prune_continuations(&store, keyed, CLOSE), 0);
        assert_eq!(prune_continuations(&store, keyed, CLOSE + 1), 5);
        assert_eq!(
            values::<String>(&store, "SELECT selection_id FROM account_continue"),
            ["covered-true"]
        );
        assert_eq!(prune_continuations(&store, keyed, CLOSE + 1), 1);
        assert!(values::<String>(&store, "SELECT selection_id FROM account_continue").is_empty());
        assert_eq!(prune_admissions(&store, keyed, NOW), 1);
    }
}

#[test]
fn run_only_billing_refusal_prune_keeps_only_open_unsuperseded_reports() {
    let scratch = ScratchDir::new("run-only-billing-prune");
    for keyed in [false, true] {
        let desc = crate::dev_descriptor(
            "run-only-prune",
            scratch.path().join(keyed.to_string()).to_string_lossy(),
        );
        let store = SqliteRouteStateStore::open(&desc).unwrap();
        write(&store, keyed, |tx| {
            tx.conn.execute_batch(&format!(
                "{PIN_INSERT}
                 WITH fixtures(principal,id,run,state,finish,model_decision) AS (VALUES
                     ('owner','marker-source','run','finished',4,NULL),
                     ('owner','replacement','run','started',NULL,NULL),
                     ('other-owner','foreign','run','started',NULL,NULL),
                     ('owner','globally-blocked','covered-run','started',NULL,NULL))
                 {ADMISSION_INSERT}
                 WITH fixtures(principal,selection,run,admission,previous,decision,reservation,deadline,used,wrote) AS (VALUES
                     ('owner','false-only','run','marker-source','d-source',NULL,NULL,NULL,NULL,'false'),
                     ('owner','covered-false','covered-run','globally-blocked','d-covered',NULL,NULL,NULL,NULL,'false'),
                     ('owner','covered-true','covered-run','globally-blocked','d-covered',NULL,NULL,NULL,NULL,'true'))
                 {MARKER_INSERT}"
            )).map_err(err)?;
            for (id, principal, run, evidence) in [
                (
                    "keep",
                    "owner",
                    "run",
                    crate::ObservationEvidence::RunOnlyBillingRefusal,
                ),
                (
                    "foreign",
                    "other-owner",
                    "run",
                    crate::ObservationEvidence::RunOnlyBillingRefusal,
                ),
                (
                    "superseded",
                    "owner",
                    "covered-run",
                    crate::ObservationEvidence::RunOnlyBillingRefusal,
                ),
                ("unmarked", "owner", "run", crate::ObservationEvidence::None),
            ] {
                tx.insert_observation((&crate::AccountObservationRow {
                    observation_id: id.into(),
                    principal: principal.into(),
                    runner: "runner-a".into(),
                    event_id: format!("event-{id}"),
                    kind: "credential_refused".into(),
                    admission_id: None,
                    bound: false,
                    observation_json: serde_json::json!({
                        "provider_code":"billing_exhausted", "run_id":run, "credential_id":"key-a"
                    }).to_string(),
                    effects_json: "[]".into(),
                    received_at: 5,
                }, evidence))?;
            }
            Ok(())
        });
        assert_eq!(prune_observations(&store, keyed, OLD), 3);
        assert_eq!(prune_continuations(&store, keyed, OLD), 0);
        assert_eq!(values::<String>(&store, OBSERVATIONS), ["keep"]);
        drop(store);

        let store = SqliteRouteStateStore::open(&desc).unwrap();
        let reports = evidence(&store).run_only_billing_refusals;
        assert_eq!(reports.len(), 1);
        assert_eq!(reports[0].observation_id, "keep");
        write(&store, keyed, |tx| {
            assert!(tx.mark_admission_finished("owner", "replacement", CLOSE)?);
            Ok(())
        });
        assert_eq!(prune_observations(&store, keyed, OLD), 1);
        assert!(evidence(&store).run_only_billing_refusals.is_empty());
        assert_eq!(prune_continuations(&store, keyed, CLOSE), 0);
        assert_eq!(prune_continuations(&store, keyed, CLOSE + 1), 1);
        assert_eq!(
            values::<String>(
                &store,
                "SELECT selection_id FROM account_continue ORDER BY selection_id"
            ),
            ["covered-false", "covered-true"],
        );
    }
}

#[test]
fn run_evidence_retention_index_upgrade_preserves_legacy_rows() {
    let scratch = ScratchDir::new("run-evidence-retention-upgrade");
    let desc = crate::dev_descriptor(
        "run-clock-upgrade",
        scratch.path().join("db").to_string_lossy(),
    );
    let old = SqliteRouteStateStore::open_at_version_for_test(&desc, 118).unwrap();
    write(&old, false, |tx| {
        tx.conn.execute_batch(&format!(
        "INSERT INTO account_continue (principal,selection_id,request_json,answer_json,run_id,admission_id,previous_decision_id)
         VALUES ('owner','legacy','not-json','legacy-answer','legacy-run','admission','decision');
         WITH fixtures(id,principal,kind,admission,bound,body,effects) AS (VALUES
             ('legacy','owner','signed_out','admission',1,'not-json','legacy-effects'))
         {OBSERVATION_INSERT}"
    )).map_err(err)
    });
    drop(old);
    let upgraded = SqliteRouteStateStore::open(&desc).unwrap();
    assert_eq!(
        values::<String>(
            &upgraded,
            "SELECT request_json || ':' || answer_json FROM account_continue"
        ),
        ["not-json:legacy-answer"]
    );
    assert_eq!(
        values::<String>(
            &upgraded,
            "SELECT observation_json || ':' || effects_json FROM account_observation"
        ),
        ["not-json:legacy-effects"]
    );
    assert_eq!(prune_observations(&upgraded, true, OLD), 1);
    assert_eq!(prune_continuations(&upgraded, true, OLD), 1);
}

#[test]
fn run_evidence_retention_recheck_seeks_past_unrelated_closed_runs() {
    use std::sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    };

    let scratch = ScratchDir::new("run-evidence-retention-bounds");
    let desc = crate::dev_descriptor("run-bounds", scratch.path().join("db").to_string_lossy());
    let store = SqliteRouteStateStore::open(&desc).unwrap();
    store.store.with_conn_mut(|conn| {
        conn.execute_batch(&format!(
            "{PIN_INSERT}
             WITH fixtures(principal,id,run,state,finish,model_decision) AS (VALUES
                ('owner','billing','billing-run','finished',90,NULL),
                ('owner','sign-in','sign-in-run','finished',90,NULL))
             {ADMISSION_INSERT}
             WITH fixtures(principal,selection,run,admission,previous,decision,reservation,deadline,used,wrote) AS (VALUES
                 ('owner','hold','billing-run','billing','d-first',NULL,NULL,NULL,NULL,'true'),
                 ('owner','block','noisy-run','source','d-first',NULL,NULL,NULL,NULL,'true'))
             {MARKER_INSERT}
             WITH fixtures(id,principal,kind,admission,bound,body,effects) AS (VALUES
                ('trusted','owner','signed_out','gone',1,
                 '{{\"run_id\":\"sign-in-run\",\"exhausted\":{{\"credential_id\":\"example-key\"}}}}',
                 '[{{\"effect\":\"signed_out_fence\"}}]'))
             {OBSERVATION_INSERT}"
        ))?;
        let measure = |conn: &mut Connection| -> rusqlite::Result<u64> {
            let steps = Arc::new(AtomicU64::new(0));
            let counter = steps.clone();
            conn.progress_handler(1, Some(move || {
                counter.fetch_add(1, Ordering::Relaxed);
                false
            }))?;
            let tx = crate::write_transaction(conn)?;
            steps.store(0, Ordering::Relaxed);
            let writer = AccountTx::sql(&tx);
            assert!(writer.delete_account_admissions_returning(OLD, &[1, 2], NOW).unwrap().is_empty());
            assert!(writer.delete_account_continuations_returning(90, &[1]).unwrap().is_empty());
            let deleted = writer.delete_account_continuations_returning(90, &[2]).unwrap();
            assert_eq!(deleted.len(), 1);
            assert_eq!(deleted[0].selection_id, "block");
            let measured = steps.load(Ordering::Relaxed);
            tx.rollback()?;
            conn.progress_handler(0, None::<fn() -> bool>)?;
            Ok(measured)
        };
        let base = measure(conn)?;
        conn.execute_batch(&format!(
            "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<5000),
               fixtures(principal,id,run,state,finish,model_decision) AS (
                 SELECT 'owner','extra-'||i,'extra-run-'||i,'finished',190,NULL FROM n)
             {ADMISSION_INSERT}
             WITH fixtures(principal,selection,run,admission,previous,decision,reservation,deadline,used,wrote) AS (
                SELECT principal,admission_id,run_id,admission_id,'d-extra',NULL,NULL,NULL,NULL,'false'
                FROM account_admission WHERE admission_id LIKE 'extra-%')
             {MARKER_INSERT}
             WITH fixtures(principal,selection,run,admission,previous,decision,reservation,deadline,used,wrote) AS (
                 SELECT principal,'noisy-'||admission_id,'noisy-run',admission_id,'d-extra',NULL,NULL,NULL,NULL,'false'
                 FROM account_admission WHERE admission_id LIKE 'extra-%')
             {MARKER_INSERT}
             WITH fixtures(id,principal,kind,admission,bound,body,effects) AS (
                SELECT admission_id,principal,'signed_out',admission_id,1,
                  json_object('run_id',run_id,'exhausted',json_object('credential_id','key-extra')),
                  '[{{\"effect\":\"signed_out_fence\"}}]'
                FROM account_admission WHERE admission_id LIKE 'extra-%')
             {OBSERVATION_INSERT}"
        ))?;
        let grown = measure(conn)?;
        assert!(grown <= base + 100, "unrelated admissions and marked runs: {base} -> {grown} VM steps");
        Ok(())
    }).unwrap();
}
