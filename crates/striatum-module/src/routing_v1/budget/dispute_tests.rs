use super::disputes::MAX_DISPUTES;
use super::*;

const NOW: u64 = 1_800_000_000_000;
const WEEK_MS: u64 = 7 * 24 * 60 * 60 * 1000;
const OWNER: &str = "fixture-owner";

fn key(id: &str) -> Key {
    ("reserved:runner-one".into(), id.into())
}

/// One more dispute than fits, all of them later than the ones in `state`.
fn overfill(state: &mut State, now: u64) {
    for other in 0..MAX_DISPUTES {
        state.dispute(
            key(&format!("fixture-other-{other}")),
            OWNER,
            None,
            false,
            now,
        );
    }
}

fn hold(id: &str) -> RunHold {
    RunHold {
        recovered_from: None,
        hold: BudgetHold::new(id, NOW + 1_000).with_owner(OWNER),
        placed_by: Some(OWNER.into()),
        unannounced: true,
        run_owned: true,
    }
}

#[test]
fn a_settled_dispute_makes_room_but_a_live_runs_doesnt() {
    let mut state = State::default();
    state.dispute(key("fixture-refused"), OWNER, None, false, NOW);
    state.dispute(key("fixture-run"), OWNER, None, true, NOW);
    overfill(&mut state, NOW);
    assert_eq!(state.disputes.len(), MAX_DISPUTES);
    assert!(!state.disputes.contains(&key("fixture-refused"), OWNER));
    assert!(state.disputes.contains(&key("fixture-run"), OWNER));
    // The run is the oldest one by now, so it's next once it ended.
    state.disputes.run_ended(&key("fixture-run"));
    state.dispute(key("fixture-newest"), OWNER, None, false, NOW);
    assert!(!state.disputes.contains(&key("fixture-run"), OWNER));
    assert!(state.disputes.contains(&key("fixture-newest"), OWNER));
    assert_eq!(state.disputes.len(), MAX_DISPUTES);
}

#[test]
fn a_run_whose_end_nobody_reported_isnt_kept_forever() {
    let mut state = State::default();
    for run in ["fixture-silent", "fixture-heard"] {
        state.dispute(key(run), OWNER, None, true, NOW);
    }
    state
        .disputes
        .run_is_live(&key("fixture-heard"), NOW + WEEK_MS - 1);
    overfill(&mut state, NOW + WEEK_MS);
    assert!(!state.disputes.contains(&key("fixture-silent"), OWNER));
    assert!(state.disputes.contains(&key("fixture-heard"), OWNER));
}

#[test]
fn a_dispute_stays_while_its_hold_or_a_card_under_its_id_does() {
    let mut state = State::default();
    let [held, carded] = ["fixture-held", "fixture-carded"].map(key);
    let sibling = key("fixture-sibling");
    state.dispute(held.clone(), OWNER, None, false, NOW);
    state.dispute(carded.clone(), OWNER, None, false, NOW);
    // Another admission goes on with the disputed hold, and one has a card.
    state
        .disputes
        .allowed(&held, OWNER, Some("fixture-hold"), false);
    state.holds.insert(sibling.clone(), hold("fixture-hold"));
    state.pending_cards.insert(
        sibling.clone(),
        carded.1.clone(),
        PendingCard {
            card_id: "fixture-card".into(),
            owner: OWNER.into(),
            hold_id: None,
            run: None,
            expires_at_ms: None,
        },
    );
    overfill(&mut state, NOW);
    assert!(state.disputes.covers_hold(OWNER, "fixture-hold"));
    assert!(!state
        .disputes
        .covers_hold("fixture-other-owner", "fixture-hold"));
    assert!(state.disputes.contains(&carded, OWNER));

    state.holds.remove(&sibling);
    state.pending_cards.take(&sibling);
    for other in ["fixture-a", "fixture-b", "fixture-c"] {
        state.dispute(key(other), OWNER, None, false, NOW);
    }
    assert!(!state.disputes.contains(&held, OWNER));
    assert!(!state.disputes.contains(&carded, OWNER));
    assert_eq!(state.disputes.len(), MAX_DISPUTES);
}
