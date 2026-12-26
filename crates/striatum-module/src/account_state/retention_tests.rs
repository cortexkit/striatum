use super::*;
use offers::{counts, offer, original};

const DAY: i64 = 24 * 60 * MINUTE;
const NOW: i64 = T + 40 * DAY;

fn admissions(store: &SqliteRouteStateStore, now: i64, limit: usize) -> usize {
    run(store, now, move |tx| {
        tx.prune_account_admissions(now - 30 * DAY, limit, now)
    })
    .unwrap()
}

fn continuations(store: &SqliteRouteStateStore, now: i64, limit: usize) -> usize {
    run(store, now, move |tx| {
        tx.prune_account_continuations(now - 7 * DAY, limit)
    })
    .unwrap()
}

fn exists(store: &SqliteRouteStateStore, id: &str) -> bool {
    store
        .account_transaction(|tx| tx.admission("p", id))
        .unwrap()
        .is_some()
}

fn observe(store: &SqliteRouteStateStore, id: &str, now: i64) {
    let id = id.to_owned();
    run(store, now, move |tx| {
        let row = tx.admission("p", &id)?.expect("remaining admission");
        tx.observe_admission(&row, now)
    })
    .unwrap();
}

fn restart(
    scratch: &cortexkit_test_support::ScratchDir,
    store: Arc<SqliteRouteStateStore>,
    owner: Arc<StateOwner>,
    now: i64,
) -> (Arc<SqliteRouteStateStore>, Arc<StateOwner>) {
    drop(owner);
    drop(store);
    let store = open(scratch);
    let owner = install(&store, now);
    (store, owner)
}

#[test]
fn retention_prunes_legacy_rows_and_lapsed_runs_but_not_recent_observations() {
    let (_scratch, store, owner) = fixture("retention-observation");
    for (id, state) in [
        ("released", "released"),
        ("unstarted", "reserved"),
        ("pre-migration-finished", "finished"),
        ("lapsed", "started"),
        ("observed", "started"),
    ] {
        let mut row = row(id, T);
        row.state = state.into();
        if state != "reserved" {
            row.started_at = Some(T);
            row.run_id = Some(id.into());
        }
        if state == "released" {
            row.released_at = Some(T);
        }
        if state == "finished" {
            row.finished_at = Some(T);
        }
        if state == "started" {
            row.last_observed_at = Some(if id == "observed" { NOW - MINUTE } else { T });
        }
        reserve(&store, row, T);
    }
    counts(&store, &owner, NOW, [1, 0, 0]);
    assert_eq!(admissions(&store, NOW, 100), 4);
    for id in ["released", "unstarted", "pre-migration-finished", "lapsed"] {
        assert!(!exists(&store, id), "{id} should be pruned");
    }
    assert!(exists(&store, "observed"));
    counts(&store, &owner, NOW, [1, 0, 0]);
}

#[test]
fn retention_checks_open_windows_independently_of_the_cutoff() {
    let (_scratch, store, owner) = fixture("retention-open-window");
    original(&store);
    reserve(&store, row("reserved", T), T);
    let cutoff = T + 4 * MINUTE;
    assert_eq!(
        run(&store, T + 30_000, move |tx| {
            striatum_store::AccountTx::prune_account_admissions(
                tx.sql_for_test(),
                cutoff,
                100,
                T + 30_000,
            )
        })
        .unwrap(),
        0,
        "the native count-only form must also respect an open window"
    );
    assert_eq!(
        run(&store, T + 30_000, move |tx| {
            tx.prune_account_admissions(cutoff, 100, T + 30_000)
        })
        .unwrap(),
        0
    );
    counts(&store, &owner, T + 30_000, [2, 0, 0]);
    assert_eq!(
        run(&store, T + 5 * MINUTE, move |tx| {
            tx.prune_account_admissions(cutoff, 100, T + 5 * MINUTE)
        })
        .unwrap(),
        1
    );
    assert!(exists(&store, "original"));
    assert_eq!(
        run(&store, T + 30 * MINUTE, move |tx| {
            tx.prune_account_admissions(cutoff, 100, T + 30 * MINUTE)
        })
        .unwrap(),
        1
    );
    counts(&store, &owner, T + 30 * MINUTE, [0, 0, 0]);
}

fn finished_move_with_sibling(store: &SqliteRouteStateStore, fresh: bool) {
    original(store);
    reserve(store, row("sibling", T), T);
    start(store, "p", "sibling", "run", T);
    run(store, T + 1, |tx| {
        offer(tx, "b", "original", "decision-original", "b", T + 1)?;
        tx.use_continuation("decision-b", T + 1)?;
        tx.mark_admission_finished("p", "original", T + 2)?;
        tx.finish_continuations("p", "original", "run", T + 2)
    })
    .unwrap();
    if fresh {
        observe(store, "sibling", NOW - MINUTE);
    }
}

#[test]
fn retention_keeps_closed_source_evidence_for_a_fresh_succeeded_sibling() {
    let (scratch, store, owner) = fixture("retention-fresh-sibling");
    finished_move_with_sibling(&store, true);
    counts(&store, &owner, NOW, [0, 0, 0]);
    admissions(&store, NOW, 100);
    assert!(exists(&store, "original"));
    assert_eq!(continuations(&store, NOW, 100), 0);
    counts(&store, &owner, NOW, [0, 0, 0]);
    let (store, owner) = restart(&scratch, store, owner, NOW);
    observe(&store, "sibling", NOW);
    counts(&store, &owner, NOW, [0, 0, 0]);
}

#[test]
fn retention_removes_due_succeeded_sibling_before_its_closed_source() {
    let (_scratch, store, owner) = fixture("retention-due-sibling");
    finished_move_with_sibling(&store, false);
    counts(&store, &owner, NOW, [0, 0, 0]);
    admissions(&store, NOW, 100);
    assert!(!exists(&store, "sibling"));
    assert!(exists(&store, "original"));
    admissions(&store, NOW, 100);
    assert!(!exists(&store, "original"));
    assert_eq!(continuations(&store, NOW, 100), 1);
    counts(&store, &owner, NOW, [0, 0, 0]);
}

#[test]
fn retention_one_row_batches_keep_source_until_all_other_succeeded_rows_go() {
    let (scratch, mut store, mut owner) = fixture("retention-batch-source");
    original(&store);
    for id in ["sibling-1", "sibling-2"] {
        reserve(&store, row(id, T), T);
        start(&store, "p", id, "run", T);
    }
    run(&store, T + 1, |tx| {
        offer(tx, "b", "original", "decision-original", "b", T + 1)?;
        tx.use_continuation("decision-b", T + 1)?;
        tx.mark_admission_finished("p", "b", T + 2)
    })
    .unwrap();
    for pass in 0..5 {
        // Each late attempt is allowed to renew observation time. Advance the
        // next pass so that the remaining row is genuinely due again.
        let now = NOW + pass * 40 * DAY;
        admissions(&store, now, 1);
        continuations(&store, now, 1);
        let remaining = ["sibling-1", "sibling-2"]
            .into_iter()
            .find(|id| exists(&store, id));
        if let Some(id) = remaining {
            assert!(exists(&store, "original"));
            observe(&store, id, now);
            counts(&store, &owner, now, [0, 0, 0]);
            (store, owner) = restart(&scratch, store, owner, now);
            observe(&store, id, now + 1);
        }
        counts(&store, &owner, now + 1, [0, 0, 0]);
    }
    assert!(!exists(&store, "original"));
    assert!(!exists(&store, "b"));
    assert_eq!(continuations(&store, NOW + 200 * DAY, 1), 0);
}

#[test]
fn retention_reservation_liveness_uses_values_not_deletion_dependencies() {
    for limit in [1, 100] {
        let (_scratch, store, owner) = fixture("retention-lapsed-move");
        original(&store);
        run(&store, T + 1, |tx| {
            offer(tx, "b", "original", "decision-original", "b", T + 1)?;
            tx.use_continuation("decision-b", T + 1)
        })
        .unwrap();
        counts(&store, &owner, NOW, [0, 0, 0]);
        let mut deleted = [0, 0];
        for _ in 0..3 {
            deleted[0] += admissions(&store, NOW, limit);
            deleted[1] += continuations(&store, NOW, limit);
            counts(&store, &owner, NOW, [0, 0, 0]);
        }
        assert_eq!(deleted, [2, 1]);
    }
    let (_scratch, store, owner) = fixture("retention-live-move");
    original(&store);
    run(&store, NOW - MINUTE, |tx| {
        offer(tx, "b", "original", "decision-original", "b", NOW - MINUTE)?;
        tx.use_continuation("decision-b", NOW - MINUTE)
    })
    .unwrap();
    counts(&store, &owner, NOW, [0, 1, 0]);
    assert_eq!(admissions(&store, NOW, 100), 0);
    counts(&store, &owner, NOW, [0, 1, 0]);
}

#[test]
fn retention_keeps_a_predecessor_reservation_and_offer_for_its_succeeded_sibling() {
    let (scratch, store, owner) = fixture("retention-reservation-source");
    original(&store);
    run(&store, T + 1, |tx| {
        offer(tx, "b", "original", "decision-original", "b", T + 1)?;
        tx.use_continuation("decision-b", T + 1)
    })
    .unwrap();
    let mut sibling = row("b-sibling", T + 2);
    sibling.account_id = "b".into();
    reserve(&store, sibling, T + 2);
    start(&store, "p", "b-sibling", "run", T + 2);
    run(&store, T + 3, |tx| {
        offer(tx, "c", "original", "decision-b", "c", T + 3)?;
        tx.use_continuation("decision-c", T + 3)?;
        tx.mark_admission_finished("p", "original", T + 4)?;
        tx.finish_continuations("p", "original", "run", T + 4)
    })
    .unwrap();
    observe(&store, "b-sibling", NOW - MINUTE);
    counts(&store, &owner, NOW, [0, 0, 0]);
    admissions(&store, NOW, 100);
    assert!(exists(&store, "b"));
    assert_eq!(continuations(&store, NOW, 100), 0);
    let (store, owner) = restart(&scratch, store, owner, NOW);
    observe(&store, "b-sibling", NOW);
    counts(&store, &owner, NOW, [0, 0, 0]);
}

#[test]
fn retention_keeps_the_second_used_offer_while_its_predecessor_is_started() {
    let (_scratch, store, owner) = fixture("retention-started-predecessor");
    reserve(&store, row("original", T), T);
    run(&store, T, |tx| {
        tx.mark_admission_expired("p", "original")?;
        offer(tx, "b", "original", "decision-original", "b", T)?;
        tx.use_continuation("decision-b", T)?;
        offer(tx, "c", "original", "decision-b", "c", T + 1)?;
        tx.use_continuation("decision-c", T + 1)?;
        tx.mark_admission_finished("p", "c", T + 2)
    })
    .unwrap();
    assert_eq!(continuations(&store, NOW, 100), 0);
    assert!(exists(&store, "b"));
    counts(&store, &owner, NOW, [0, 0, 0]);
}

#[test]
fn retention_prunes_offer_chains_last_first_without_changing_a_later_hold() {
    let (scratch, mut store, mut owner) = fixture("retention-offer-chain");
    reserve(&store, row("original", T), T);
    // An expired original cannot be a fork parent, so its used chain can
    // retire once succession evidence no longer needs each offer.
    run(&store, T, |tx| tx.mark_admission_expired("p", "original")).unwrap();
    run(&store, T + 1, |tx| {
        offer(tx, "b", "original", "decision-original", "b", T + 1)?;
        tx.use_continuation("decision-b", T + 1)
    })
    .unwrap();
    reserve(&store, row("later", T + 2), T + 2);
    start(&store, "p", "later", "run", T + 2);
    run(&store, T + 3, |tx| {
        offer(tx, "c", "original", "decision-b", "c", T + 3)?;
        tx.use_continuation("decision-c", T + 3)?;
        tx.finish_continuations("p", "original", "run", NOW - 8 * DAY)
    })
    .unwrap();
    observe(&store, "later", NOW - MINUTE);
    counts(&store, &owner, NOW, [1, 0, 0]);
    for expected in [1, 1, 0] {
        assert_eq!(continuations(&store, NOW, 1), expected);
        // Without the first offer, reload resolves the second offer's source
        // to the original admission instead of the first reservation. That
        // would incorrectly succeed the new hold on the original account.
        (store, owner) = restart(&scratch, store, owner, NOW);
        counts(&store, &owner, NOW, [1, 0, 0]);
    }
}

/// One conversation that never ends: a live affinity on one pin, and an
/// admission in each state an agent's chat leaves behind, at several ages.
#[test]
fn a_pass_deletes_the_old_admissions_of_a_conversation_still_in_use() {
    let (_scratch, store, owner) = fixture("retention-permanent-conversation");
    let _clock = crate::InjectedClock::set(NOW as u64);
    let decision = |id: String, created_at| striatum_store::AccountDecisionRecord {
        decision_id: id,
        mode: striatum_store::DECISION_MODE_SERVE.into(),
        trigger: "request".into(),
        principal: "p".into(),
        admission_id: None,
        request_mode: Some("admit".into()),
        provider: "provider".into(),
        model: "m1".into(),
        family: "m1".into(),
        outcome: "admit".into(),
        code: "cold_scored".into(),
        account_id: None,
        credential_id: None,
        policy_version: 2,
        decision_json: "{}".into(),
        context_json: None,
        created_at,
    };
    let mut rows = Vec::new();
    for days in [90, 60, 31, 20, 2] {
        for state in ["finished", "released", "started", "expired"] {
            let at = NOW - days * DAY;
            let mut row = row(&format!("{state}-{days}"), at);
            row.state = state.into();
            if matches!(state, "finished" | "started") {
                row.run_id = Some(row.admission_id.clone());
                row.started_at = Some(at);
                row.last_observed_at = Some(at);
            }
            row.finished_at = (state == "finished").then_some(at);
            row.released_at = (state == "released").then_some(at);
            rows.push(row);
        }
    }
    let mut running = row("running", NOW - 40 * DAY);
    running.state = "started".into();
    running.run_id = Some("running".into());
    running.started_at = Some(NOW - 40 * DAY);
    running.last_observed_at = Some(NOW - MINUTE);
    rows.push(running);
    for row in &mut rows {
        row.conversation_hash = "permanent".into();
        row.pin_id = "pin-permanent".into();
    }
    let first = rows[0].clone();
    let pin = AccountPinRow {
        pin_id: first.pin_id.clone(),
        principal: first.principal.clone(),
        conversation_hash: first.conversation_hash.clone(),
        provider: first.provider.clone(),
        pin_generation: 1,
        affinity_model: first.model.clone(),
        account_id: first.account_id.clone(),
        credential_id: first.credential_id.clone(),
        pin_mode: "conversation_lease".into(),
        previous_pin_id: None,
        decision_id: "decision-pin".into(),
        created_at: first.committed_at,
    };
    let affinity = AccountAffinityRow {
        principal: first.principal.clone(),
        conversation_hash: first.conversation_hash.clone(),
        provider: first.provider.clone(),
        affinity_model: first.model.clone(),
        pin_id: first.pin_id.clone(),
        pin_generation: 1,
        account_id: first.account_id.clone(),
        credential_id: first.credential_id.clone(),
        credential_binding_revision: 1,
        policy_version: 2,
        initial_demand_bytes: 1,
        created_at: first.committed_at,
        last_used_at: NOW - 2 * DAY,
        expires_at: NOW + 5 * DAY,
        lease_valid_until: Some(NOW - 2 * DAY),
    };
    run(&store, NOW, move |tx| {
        tx.insert_pin(&pin)?;
        tx.insert_decision(&decision("decision-pin".into(), pin.created_at))?;
        tx.put_affinity(&affinity, None)?;
        for row in &rows {
            tx.insert_decision(&decision(row.decision_id.clone(), row.committed_at))?;
            tx.insert_admission(row)?;
        }
        Ok(())
    })
    .unwrap();
    assert_fresh_load_for_test(&store, NOW, "before the pass");

    let pass = || {
        crate::retention::run_retention_pass(
            &store,
            &crate::retention::RetentionWindows::default(),
            NOW,
            &crate::retention::PassBudget {
                pause: std::time::Duration::ZERO,
                ..Default::default()
            },
        )
    };
    let report = pass();
    assert_eq!(report.account_admissions, 12);
    assert_eq!(report.account_decisions, 12, "gone in the same pass");
    assert_eq!((report.account_affinities, report.account_pins), (0, 0));

    let mut kept = vec!["running".to_owned()];
    for state in ["finished", "released", "started", "expired"] {
        for days in [90, 60, 31] {
            assert!(
                !exists(&store, &format!("{state}-{days}")),
                "{state}-{days}"
            );
        }
        kept.extend([20, 2].map(|days| format!("{state}-{days}")));
    }
    for id in &kept {
        assert!(exists(&store, id), "{id}");
    }
    let mut decisions: Vec<_> = store
        .account_decisions(striatum_store::DECISION_MODE_SERVE, 100)
        .unwrap()
        .into_iter()
        .map(|row| row.decision_id)
        .collect();
    decisions.sort();
    // The live pin still names the decision that made it, however old.
    let mut wanted = vec!["decision-pin".to_owned()];
    wanted.extend(kept.iter().map(|id| format!("decision-{id}")));
    wanted.sort();
    assert_eq!(decisions, wanted);

    let state = owner.published_snapshot().unwrap();
    let mut open: Vec<_> = state
        .admissions
        .open
        .iter()
        .map(|((_, id), _)| id.as_str())
        .collect();
    open.sort();
    assert_eq!(
        open,
        [
            "expired-2",
            "expired-20",
            "running",
            "started-2",
            "started-20"
        ]
    );
    assert_eq!(
        state.admissions.demand("provider", "a", None).len(),
        7,
        "every kept admission but the two released ones"
    );
    assert_eq!(
        state
            .admissions
            .pin_started
            .iter()
            .map(|(_, count)| *count)
            .sum::<u64>(),
        5,
        "the finished, started and running rows left on the current pin"
    );
    counts(&store, &owner, NOW, [1, 0, 0]);
    assert_fresh_load_for_test(&store, NOW, "after the pass");

    let again = pass();
    assert_eq!((again.account_admissions, again.account_decisions), (0, 0));
}
