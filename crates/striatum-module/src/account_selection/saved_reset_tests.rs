use super::*;
use crate::saved_resets::SavedResets;

const NOW: i64 = 1_798_000_000_000;

fn logins(count: usize) -> Vec<ListedCredential> {
    (0..count)
        .map(|index| ListedCredential {
            id: format!("chatgpt:openai:example-{index:02}"),
            ..Default::default()
        })
        .collect()
}

/// What `rows` ask about a saved reset, all of them at the limit by their
/// readings. Only the last one shows a saved reset.
fn candidate(rows: &[ListedCredential], used: impl Fn(usize) -> f64) -> Candidate {
    let entries: Vec<_> = (0..rows.len())
        .map(|index| {
            json!({"savedResets":{"availableCount":u32::from(index + 1 == rows.len())},
                "usage":{"secondary":{"usedPercent":used(index)}}})
        })
        .collect();
    let route = Route {
        model: "gpt-5-9-mini".into(),
        logins: rows
            .iter()
            .map(|row| Login {
                row,
                account: &row.id,
                standing: Standing::AtLimit,
                refused: false,
                at_limit_by_reading: true,
            })
            .collect(),
    };
    let group = Group {
        provider: "codex",
        routes: vec![&route],
        entries: rows
            .iter()
            .map(|row| row.id.as_str())
            .zip(&entries)
            .collect(),
    };
    group.candidate(&Asker {
        owner: Some("request"),
        may_ask: true,
        may_be_let_through: true,
        refused_account: None,
    })
}

/// `insula` takes 64 logins in one question. Its answer says something about
/// those only, and the one with the saved reset is always among them.
#[test]
fn an_answer_counts_only_for_the_logins_of_its_question() {
    for count in [64, 65] {
        let rows = logins(count);
        let resets = SavedResets::default();
        resets.observe_usage(&json!({"savedResetUse":{"codex":"when_work_stops"}}));
        let mut questions = resets.asker().unwrap();
        let all = candidate(&rows, |_| 100.0);
        assert_eq!(all.unconfirmed.len(), count);
        assert!(resets
            .help(std::slice::from_ref(&all), Some("request"), NOW)
            .is_some());

        let asked = questions.try_recv().unwrap();
        let body = asked.question.body();
        let sent = body["params"]["credential_refs"].as_array().unwrap();
        assert_eq!(sent.len(), 64);
        assert_eq!(sent[0], rows[count - 1].id, "the one with a saved reset");
        assert_eq!(json!(asked.question.credential_refs), json!(sent));

        resets.answer_for_test(
            &asked,
            &json!({"result":{"outcome":"none","reason":"account_has_room"}}),
            NOW,
        );
        for row in &rows {
            let only = Candidate {
                unconfirmed: vec![row.id.clone()],
                ..all.clone()
            };
            let goes = resets.help(&[only], None, NOW) == Some(Help::LetThrough(row.id.clone()));
            assert_eq!(goes, sent.contains(&json!(row.id)), "{count}: {}", row.id);
        }

        // Another number of a login that the question left out says nothing
        // about its answer. One of a login that it named ends the rest.
        let left_out = rows.iter().position(|row| !sent.contains(&json!(row.id)));
        assert_eq!(left_out.is_some(), count == 65);
        if let Some(left_out) = left_out {
            let moved = candidate(&rows, |index| if index == left_out { 99.0 } else { 100.0 });
            resets.help(&[moved], None, NOW);
            assert!(questions.try_recv().is_err());
        }
        let moved = candidate(&rows, |index| if index == 0 { 99.0 } else { 100.0 });
        resets.help(&[moved], None, NOW);
        assert!(questions.try_recv().is_ok());
    }
}

/// The reading after a use can show the reset gone before it shows the limit
/// back. Other work that could go to that login still waits for it, although
/// its own question would have no room for a login without a saved reset.
#[test]
fn the_login_of_a_used_reset_keeps_other_work_waiting() {
    let rows = logins(65);
    let resets = SavedResets::default();
    resets.observe_usage(&json!({"savedResetUse":{"codex":"when_work_stops"}}));
    let mut questions = resets.asker().unwrap();
    let one = candidate(&rows[64..], |_| 100.0);
    resets.help(&[one], Some("request"), NOW);
    let asked = questions.try_recv().unwrap();
    assert_eq!(asked.question.credential_refs, [rows[64].id.clone()]);
    resets.answer_for_test(&asked, &json!({"result":{"outcome":"used"}}), NOW);

    let mut other = candidate(&rows, |_| 100.0);
    other.has_saved_reset = false;
    other.question.credential_refs = rows[..64].iter().map(|row| row.id.clone()).collect();
    assert!(matches!(
        resets.help(&[other], Some("other"), NOW),
        Some(Help::Wait(_))
    ));
}
