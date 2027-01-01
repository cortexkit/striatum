use std::{collections::BTreeMap, sync::Arc};

use rusqlite::Connection;
use serde_json::json;
use striatum_store::{
    AccountCommandKind, ApprovalIssuer, ApprovalIssuerKey, KeySearchCard, KeySearchChange,
    KeySearchEstimateCoverage, KeySearchLimit, KeySearchLoad, KeySearchOutcome, KeySearchQuestion,
    KeySearchQuestionBody, KeySearchQuestionKind, KeySearchRecord, KeySearchRefusal,
    KeySearchWrite, SearchRevision, SpendingRecords, SpendingRunKey, SqliteRouteStateStore,
};

use super::{key_search, spending_records_tests, transport, Budget};
use crate::{account_state, account_writer};

const PRINCIPAL: &str = "fixture:runner";
const AT: i64 = 10;

#[test]
fn classifies_only_readable_limit_refusals_against_the_asked_credential() {
    use cortexkit_role_budget::decode_verdict_reply_with_approval;
    use key_search::{limit_refusal, LimitRefusal};

    let limit = json!({"scope":"sign_in", "id":"key-a", "period":"day",
        "limit_nanos":100, "spent_nanos":100, "resets_at_ms":2000});
    let decode = |result| {
        decode_verdict_reply_with_approval(&serde_json::to_vec(&json!({"result":result})).unwrap())
    };
    let mut refused = json!({"decision":"refuse", "limit":limit});
    for reason in [None, Some("limit_reached")] {
        if let Some(reason) = reason {
            refused["limit"]["reason"] = json!(reason);
        }
        let reply = decode(refused.clone()).unwrap();
        assert!(matches!(limit_refusal(Some(&reply.verdict), "key-a"),
            Some(LimitRefusal::Own(limit)) if limit.resets_at_ms == 2000));
        assert!(matches!(limit_refusal(Some(&reply.verdict), "key-b"),
            Some(LimitRefusal::Wider(limit)) if limit.id.as_deref() == Some("key-a")));
    }
    let mut wider = refused.clone();
    wider["limit"]["scope"] = json!("project");
    assert!(matches!(
        limit_refusal(Some(&decode(wider).unwrap().verdict), "key-a"),
        Some(LimitRefusal::Wider(_))
    ));

    for reason in ["totals_unsynced", "future_reason"] {
        refused["limit"]["reason"] = json!(reason);
        assert!(limit_refusal(Some(&decode(refused.clone()).unwrap().verdict), "key-a").is_none());
    }
    for result in [
        json!({"decision":"pending", "limit":limit, "card_id":"fixture-card"}),
        json!({"decision":"wait", "retry_after_ms":20}),
    ] {
        assert!(limit_refusal(Some(&decode(result).unwrap().verdict), "key-a").is_none());
    }
    let malformed = decode(json!({"decision":"refuse", "limit":{"scope":"sign_in"}}));
    assert!(malformed.is_err());
    assert!(limit_refusal(malformed.ok().as_ref().map(|reply| &reply.verdict), "key-a").is_none());
    assert!(limit_refusal(None, "key-a").is_none());
}

fn key(id: &str) -> SpendingRunKey {
    (PRINCIPAL.into(), id.into())
}

fn question(credential_id: &str) -> KeySearchQuestion {
    KeySearchQuestion {
        body: KeySearchQuestionBody {
            request_id: "spending-request".into(),
            kind: KeySearchQuestionKind::Model,
            est_cost_nanos: Some(12),
            max_cost_nanos: Some(20),
            agent_id: Some("fixture-agent".into()),
            project_id: Some("fixture-project".into()),
            credential_id: credential_id.into(),
            decision_id: Some("fixture-decision".into()),
            hold_id: None,
            card: Some(KeySearchCard::Never),
            est_covers: Some(KeySearchEstimateCoverage::Run),
            strict_placement: Some(true),
            run_id: Some("fixture-run".into()),
            run: None,
        },
        carried_choice: true,
        sent_at_ms: 1_000,
        asked_rate_bits: None,
        first_step_nanos: None,
        asked_output_bits: None,
    }
}

fn own_limit() -> KeySearchRefusal {
    KeySearchRefusal {
        credential_id: "key-a".into(),
        limit: KeySearchLimit {
            scope: "sign_in".into(),
            id: Some("key-a".into()),
            period: "day".into(),
            limit_nanos: 100,
            spent_nanos: 100,
            held_nanos: Some(7),
            resets_at_ms: 2_000,
            reason: None,
        },
    }
}

fn create() -> KeySearchChange {
    KeySearchChange::Create(Box::new(KeySearchRecord {
        chosen_tier: None,
        request_fingerprint: "request-fingerprint".into(),
        card_permitted: true,
        stated_card_never: false,
        own_limits: BTreeMap::from([("key-a".into(), 2_000)]),
        first_refused: Some(own_limit()),
        wider_refused: None,
        last_refused: None,
        return_expires_at_ms: None,
        issuer: "fixture-tracker".into(),
        source: None,
        outstanding: question("key-b"),
        retry_final: None,
        outcome: KeySearchOutcome::Outstanding,
    }))
}

#[test]
fn key_search_repeat_preserves_the_saved_run_rates() {
    let KeySearchChange::Create(mut record) = create() else {
        unreachable!()
    };
    record.outstanding.asked_rate_bits = Some([2.0_f64.to_bits(), 3.0_f64.to_bits()]);
    let mut expected = record.outstanding.clone();
    expected.sent_at_ms = 9_000;
    let progress = key_search::Progress::loaded(
        striatum_store::KeySearchEntry {
            revision: [0; 16],
            record: record.into(),
        },
        9_000,
    );
    let mut live = question("key-b");
    live.asked_rate_bits = Some([5.0_f64.to_bits(), 7.0_f64.to_bits()]);
    assert_eq!(progress.stamp_question(live.clone(), 9_000), Ok(expected));

    live.body.est_cost_nanos = Some(99);
    assert_eq!(
        progress.stamp_question(live, 9_000),
        Err("key_search_question_changed")
    );
}

#[test]
fn key_search_step_output_round_trips_and_repeats_keep_the_original_count() {
    let KeySearchChange::Create(mut record) = create() else {
        unreachable!()
    };
    record.outstanding.body.est_covers = None;
    record.outstanding.body.run_id = None;
    let legacy = serde_json::to_value(&record.outstanding).unwrap();
    assert!(legacy.get("asked_output_bits").is_none());
    assert_eq!(
        serde_json::from_value::<KeySearchQuestion>(legacy)
            .unwrap()
            .asked_output(),
        None
    );

    // Fractional output from a profile is part of the exact quote too.
    record.outstanding.asked_output_bits = Some(64_000.125_f64.to_bits());
    let encoded = serde_json::to_vec(&record.outstanding).unwrap();
    let saved: KeySearchQuestion = serde_json::from_slice(&encoded).unwrap();
    assert_eq!(saved, record.outstanding);
    let progress = key_search::Progress::loaded(
        striatum_store::KeySearchEntry {
            revision: [0; 16],
            record: record.into(),
        },
        9_000,
    );
    let mut repeated = saved.clone();
    repeated.asked_output_bits = Some(65_000.0_f64.to_bits());
    let repeated = progress.stamp_question(repeated, 9_000).unwrap();
    assert_eq!(repeated.asked_output_bits, saved.asked_output_bits);
}

#[test]
fn key_search_retry_state_table() {
    use super::key_search::{Progress, Retry};
    use std::sync::Arc;
    use striatum_store::{KeySearchEntry, KeySearchPin, KeySearchSource};
    use KeySearchOutcome::{AccountSelectionUnavailable as Closed, Outstanding, Refused};
    use Retry::{ExpiredReturn, Finished, Recheck, Repeat, Resume, Return};

    let KeySearchChange::Create(base) = create() else {
        unreachable!()
    };
    let now = 3_000_000;
    for (outcome, held, card, legacy, expected) in [
        (Outstanding, false, false, false, Resume),
        (Outstanding, false, true, false, Repeat),
        (Outstanding, false, false, true, Repeat),
        (
            Closed {
                excluded_hold_id: None,
            },
            false,
            false,
            false,
            Resume,
        ),
        (
            Closed {
                excluded_hold_id: Some("fixture-hold".into()),
            },
            true,
            false,
            false,
            Return,
        ),
        (
            Closed {
                excluded_hold_id: Some("fixture-hold".into()),
            },
            false,
            false,
            false,
            ExpiredReturn,
        ),
    ] {
        for linked in [false, true] {
            if legacy && !linked {
                continue;
            }
            let mut record = (*base).clone();
            record.outcome = outcome.clone();
            record.return_expires_at_ms = held.then_some(now);
            if legacy {
                record.outstanding.body.strict_placement = None;
            }
            record.source = linked.then(|| KeySearchSource {
                admission_id: "fixture-source".into(),
                conversation_hash: "fixture-conversation".into(),
                provider: "fixture-provider".into(),
                model: "fixture-model".into(),
                tier: "standard".into(),
                decision_id: Some("fixture-decision".into()),
                payer: None,
                project: None,
                payment_class: "fixture-payment".into(),
                requested_account: None,
                candidates: None,
                limited_keys: vec!["key-a".into()],
                baseline: KeySearchPin {
                    id: "fixture-pin".into(),
                    generation: 1,
                    credential_id: "key-a".into(),
                },
            });
            let progress = Progress::loaded(
                KeySearchEntry {
                    revision: [0; 16],
                    record: Arc::new(record),
                },
                now,
            );
            assert_eq!(
                progress.retry(now, card),
                expected,
                "{outcome:?}, linked={linked}, card={card}, legacy={legacy}"
            );
        }
    }
    for (own_reset, wide_reset, final_ask, card_open, expected) in [
        (now, None, false, false, Recheck),
        (now + 1, None, false, false, Recheck),
        (now, None, true, false, Finished),
        (now + 1, None, true, false, Finished),
        (now + 1, None, true, true, Finished),
        (now, Some(now + 1), false, false, Finished),
        (now + 1, Some(now), false, false, Resume),
        (now + 1, Some(now), true, true, Finished),
    ] {
        let mut record = (*base).clone();
        record.outcome = Refused;
        if final_ask {
            record.outstanding.body.card = None;
        }
        record.own_limits.insert("key-a".into(), own_reset);
        record.wider_refused = wide_reset.map(|reset| {
            let mut refusal = own_limit();
            refusal.limit.scope = "project".into();
            refusal.limit.resets_at_ms = reset;
            refusal
        });
        let progress = Progress::loaded(
            KeySearchEntry {
                revision: [0; 16],
                record: Arc::new(record),
            },
            now,
        );
        assert_eq!(
            progress.retry(now, card_open),
            expected,
            "own={own_reset}, wider={wide_reset:?}, final={final_ask}, open_card={card_open}"
        );
    }
}

fn parity(store: &SqliteRouteStateStore) -> SpendingRecords {
    let published = account_state::published_spending_records(store).unwrap();
    assert_eq!(
        published,
        store.account_read(|tx| tx.load_spending_records()).unwrap()
    );
    published
}

fn saved(write: KeySearchWrite) -> SearchRevision {
    let KeySearchWrite::Saved(revision) = write else {
        panic!("expected a saved search")
    };
    revision
}

#[tokio::test]
async fn key_search_writer_discards_unexpired_limits_only_after_refusal() {
    let (_scratch, store) = spending_records_tests::fixture();
    account_state::initialize_counted_at(&store, AT).unwrap();
    let search = key("fixture-retry");
    let open = saved(write(&store, &search, create()).await);
    let entry = key_search::read(&store, &search).unwrap().unwrap();
    assert!(entry.record.own_limits["key-a"] > AT as u64);
    let reopen = |expected| KeySearchChange::Advance {
        expected,
        own_limits: Default::default(),
        first_refused: None,
        wider_refused: None,
        outstanding: entry.record.outstanding.clone(),
        retry_final: None,
    };
    let budget = Budget::default();
    let turn = Arc::new(budget.flight(&search).lock_owned().await);
    assert!(
        key_search::write(&store, &turn, search.clone(), reopen(open), AT)
            .await
            .is_err()
    );
    drop(turn);
    assert_eq!(key_search::read(&store, &search).unwrap().unwrap(), entry);

    let finished = saved(
        write(
            &store,
            &search,
            KeySearchChange::FinishRefused {
                expected: open,
                own_limits: entry.record.own_limits.clone(),
                first_refused: entry.record.first_refused.clone(),
                wider_refused: None,
                last_refused: entry.record.first_refused.clone(),
            },
        )
        .await,
    );
    write(&store, &search, reopen(finished)).await;
    let reopened = key_search::read(&store, &search).unwrap().unwrap();
    assert_eq!(reopened.record.outcome, KeySearchOutcome::Outstanding);
    assert!(reopened.record.own_limits.is_empty());
}

async fn write(
    store: &SqliteRouteStateStore,
    key: &SpendingRunKey,
    change: KeySearchChange,
) -> KeySearchWrite {
    let budget = Budget::default();
    let turn = Arc::new(budget.flight(key).lock_owned().await);
    let result = key_search::write(store, &turn, key.clone(), change, AT)
        .await
        .unwrap();
    parity(store);
    result
}

pub(crate) async fn writer_witness() {
    let (_scratch, store) = spending_records_tests::fixture();
    account_state::initialize_counted_at(&store, AT).unwrap();
    let search = key("pending");
    let initial = saved(write(&store, &search, create()).await);
    let entry = key_search::read(&store, &search).unwrap().unwrap();
    assert_eq!(entry.record.first_refused, Some(own_limit()));
    assert_eq!(
        serde_json::to_value(&entry.record.outstanding).unwrap(),
        json!({
            "carried_choice": true,
            "sent_at_ms": 1_000,
            "body": {
                "request_id": "spending-request", "kind": "model", "est_cost_nanos": 12,
                "max_cost_nanos": 20, "agent_id": "fixture-agent", "project_id": "fixture-project",
                "credential_id": "key-b", "decision_id": "fixture-decision", "card": "never",
                "est_covers": "run", "strict_placement": true, "run_id": "fixture-run",
            },
        })
    );

    let mut final_question = question("key-a");
    final_question.body.est_cost_nanos = None;
    final_question.body.max_cost_nanos = None;
    final_question.body.est_covers = None;
    final_question.body.card = None;
    let advance = KeySearchChange::Advance {
        expected: initial,
        own_limits: entry.record.own_limits.clone(),
        first_refused: entry.record.first_refused.clone(),
        wider_refused: None,
        outstanding: final_question.clone(),
        retry_final: None,
    };
    let final_revision = saved(write(&store, &search, advance.clone()).await);
    let entry = key_search::read(&store, &search).unwrap().unwrap();
    assert_eq!(entry.record.outstanding, final_question);
    let wire = serde_json::to_value(&entry.record.outstanding.body).unwrap();
    assert!(!wire.as_object().unwrap().contains_key("est_cost_nanos"));
    assert!(!wire.as_object().unwrap().contains_key("card"));

    let budget = Budget::default();
    let turn = Arc::new(budget.flight(&search).lock_owned().await);
    assert!(
        key_search::write(&store, &turn, search.clone(), advance.clone(), AT)
            .await
            .is_err()
    );
    drop(turn);
    assert_eq!(key_search::read(&store, &search).unwrap().unwrap(), entry);

    let approval = ApprovalIssuer {
        key: ApprovalIssuerKey {
            issuer: "fixture-tracker".into(),
            principal: search.0.clone(),
            admission_id: search.1.clone(),
            card_id: "fixture-card".into(),
        },
        spending_request_id: Some("spending-request".into()),
        run_admission_id: None,
        resolved: false,
    };
    let pending = saved(
        write(
            &store,
            &search,
            KeySearchChange::SavePending {
                expected: final_revision,
                approval: approval.clone(),
            },
        )
        .await,
    );
    assert_ne!(pending, final_revision);
    store.reload_account_state_for_test().unwrap();
    assert_eq!(parity(&store).approvals()[&approval.key], approval);
    assert_eq!(
        account_writer::prune_key_searches(&store, AT + 1, 8).unwrap(),
        0
    );
    assert!(key_search::read(&store, &search).unwrap().is_some());
    account_writer::execute(&store, AccountCommandKind::Repair, move |tx| {
        tx.resolve_approval_issuer(&approval.key, true)
    })
    .unwrap();

    let closed = saved(
        write(
            &store,
            &search,
            KeySearchChange::Close {
                expected: pending,
                hold_id: Some("ungranted-hold".into()),
                hold_expires_at_ms: None,
            },
        )
        .await,
    );
    store.reload_account_state_for_test().unwrap();
    let state = parity(&store);
    let return_row = state.key_search_return(&search).unwrap();
    assert_eq!(
        (&*return_row.issuer, &*return_row.hold_id),
        ("fixture-tracker", "ungranted-hold")
    );
    let closed_entry = key_search::read(&store, &search).unwrap().unwrap();
    assert_eq!(closed_entry.revision, closed);
    assert!(matches!(
        closed_entry.record.outcome,
        KeySearchOutcome::AccountSelectionUnavailable { .. }
    ));
    let turn = Arc::new(budget.flight(&search).lock_owned().await);
    let mut still_closed = advance;
    if let KeySearchChange::Advance { expected, .. } = &mut still_closed {
        *expected = closed;
    }
    assert!(
        key_search::write(&store, &turn, search.clone(), still_closed.clone(), AT)
            .await
            .is_err()
    );
    drop(turn);

    assert_eq!(
        account_writer::prune_key_searches(&store, AT + 1, 8).unwrap(),
        1
    );
    assert!(parity(&store).key_search(&search).is_none());
    let replacement = saved(write(&store, &search, create()).await);
    assert_ne!(replacement, closed);
    let turn = Arc::new(budget.flight(&search).lock_owned().await);
    assert!(
        key_search::write(&store, &turn, search.clone(), still_closed, AT)
            .await
            .is_err()
    );
    drop(turn);
    assert_eq!(
        write(
            &store,
            &search,
            KeySearchChange::Delete {
                expected: replacement
            }
        )
        .await,
        KeySearchWrite::Deleted
    );

    let granted = (
        r#"session:["fixture-owner","fixture-session"]"#.into(),
        "granted".into(),
    );
    let rev = saved(write(&store, &granted, create()).await);
    let (allocator, scoped_id) =
        crate::routing_v1::accounts::allocator_admission_identity(&granted.0, &granted.1).unwrap();
    let (pin, row) = account_state::pinned_admission_for_route(
        &allocator,
        &scoped_id,
        "fixture-provider",
        "fixture-model",
        "key-account",
        "key-b",
        AT,
    );
    account_writer::execute(&store, AccountCommandKind::Admit, move |tx| {
        tx.insert_pin(&pin)?;
        tx.insert_key_search_grant(&row, rev, false)
    })
    .unwrap();
    assert!(parity(&store).key_search(&granted).is_none());
    assert!(store
        .account_read(|tx| tx.admission(&allocator, &scoped_id))
        .unwrap()
        .is_some());
    let turn = Arc::new(budget.flight(&granted).lock_owned().await);
    assert!(key_search::write(
        &store,
        &turn,
        granted.clone(),
        KeySearchChange::Delete { expected: rev },
        AT
    )
    .await
    .is_err());
    assert!(key_search::write(&store, &turn, granted, create(), AT)
        .await
        .is_err());
}

#[tokio::test]
async fn key_search_writer_commits_progress_and_keeps_mirror_in_sync() {
    writer_witness().await;
}

#[test]
fn key_search_captures_both_wire_forms_without_the_choice() {
    use cortexkit_role_budget::{CardPolicy, Kind, VerdictRequest};
    let request = VerdictRequest::new("fixture-request", Kind::Model, 42)
        .with_strict_placement()
        .with_credential_id("key-b")
        .with_card(CardPolicy::Never);
    for unpriced in [false, true] {
        let ask = transport::as_sent(&request, unpriced);
        let saved = key_search::capture(&ask, true, Default::default()).unwrap();
        assert_eq!(key_search::restore(&saved).unwrap(), ask);
        assert_eq!(saved.body.est_cost_nanos, (!unpriced).then_some(42));
        assert!(saved.carried_choice);
    }
}

#[tokio::test]
async fn key_search_failed_close_or_grant_leaves_outstanding_question() {
    let (scratch, store) = spending_records_tests::fixture();
    account_state::initialize_counted_at(&store, AT).unwrap();
    let key = key("rollback");
    let budget = Budget::default();
    let revision = saved(write(&store, &key, create()).await);
    let before = parity(&store);
    let db = Connection::open(scratch.path().join("store.db")).unwrap();
    db.execute_batch(
        "CREATE TRIGGER reject_search_change BEFORE UPDATE ON spending_key_search
        BEGIN SELECT RAISE(ABORT, 'fixture rejected search change'); END;",
    )
    .unwrap();
    {
        let turn = Arc::new(budget.flight(&key).lock_owned().await);
        let result = key_search::write(
            &store,
            &turn,
            key.clone(),
            KeySearchChange::Close {
                expected: revision,
                hold_id: Some("fixture-hold".into()),
                hold_expires_at_ms: None,
            },
            AT,
        )
        .await;
        assert!(result
            .unwrap_err()
            .text
            .contains("fixture rejected search change"));
    }
    assert_eq!(
        parity(&store),
        before,
        "a failed close must not exclude the hold"
    );
    db.execute_batch(
        "CREATE TRIGGER reject_search_grant BEFORE INSERT ON account_admission
        BEGIN SELECT RAISE(ABORT, 'fixture rejected grant'); END;",
    )
    .unwrap();
    let (pin, row) = account_state::pinned_admission_for_route(
        PRINCIPAL,
        &key.1,
        "fixture-provider",
        "fixture-model",
        "key-account",
        "key-b",
        AT,
    );
    let result = account_writer::execute(&store, AccountCommandKind::Admit, move |tx| {
        tx.insert_pin(&pin)?;
        tx.insert_key_search_grant(&row, revision, false)
    });
    assert!(result.unwrap_err().text.contains("fixture rejected grant"));
    assert_eq!(
        parity(&store),
        before,
        "a failed grant must not remove the search"
    );
}

#[tokio::test]
async fn key_search_unreadable_rows_survive_and_do_not_look_absent() {
    let (scratch, store) = spending_records_tests::fixture();
    let db = Connection::open(scratch.path().join("store.db")).unwrap();
    db.execute_batch(
        "INSERT INTO spending_key_search VALUES
        ('fixture:runner','bad','fixture:runner','bad',1,zeroblob(16),1,'not-json'),
        ('fixture:runner','newer','fixture:runner','newer',2,zeroblob(16),1,'{}');",
    )
    .unwrap();
    account_state::initialize_counted_at(&store, AT).unwrap();
    for id in ["bad", "newer"] {
        let key = key(id);
        assert_eq!(
            parity(&store).key_search(&key),
            Some(&KeySearchLoad::Unreadable)
        );
        let super::AdmissionError::Refusal(refusal) = key_search::read(&store, &key).unwrap_err()
        else {
            panic!("the unreadable search did not return a refusal");
        };
        assert_eq!(refusal.code.as_str(), "account_unservable");
        assert_eq!(
            json!(refusal.detail),
            json!({"reason":"stored_state_invalid"})
        );
    }
    assert_eq!(
        account_writer::prune_key_searches(&store, AT, 8).unwrap(),
        0
    );
    let count: i64 = db
        .query_row("SELECT count(*) FROM spending_key_search", [], |row| {
            row.get(0)
        })
        .unwrap();
    assert_eq!(count, 2);
}
