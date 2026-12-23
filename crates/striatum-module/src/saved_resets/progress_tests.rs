use super::progress::{Progress, Step, UsedPercents, REST_MS, WAIT_MS};
use super::*;

const NOW: i64 = 1_798_000_000_000;

fn used(account: &str, percent: f64) -> UsedPercents {
    [(
        account.to_owned(),
        [("weekly".to_owned(), percent.to_bits())].into(),
    )]
    .into()
}

fn candidate(provider: &str, account: &str) -> Candidate {
    Candidate {
        question: Question {
            provider: provider.into(),
            credential_refs: vec![account.into()],
            model_window_ids: vec![],
        },
        has_saved_reset: true,
        may_ask: true,
        used: used(account, 100.0),
    }
}

fn none(retry_after_ms: Option<i64>) -> Answer {
    Answer::None {
        reason: "comes_back_soon".into(),
        retry_after_ms,
    }
}

fn asked(progress: &mut Progress, candidate: &Candidate, now: i64) -> u64 {
    match progress.step(candidate, now) {
        Step::Ask { asked, wait } => {
            assert_eq!(asked.question, candidate.question);
            assert_eq!(wait.retry_at_ms, now + RETRY_MS);
            asked.number
        }
        other => panic!("expected a question, got {other:?}"),
    }
}

fn waits(progress: &mut Progress, candidate: &Candidate, now: i64) {
    match progress.step(candidate, now) {
        Step::Wait(wait) => assert_eq!(wait.retry_at_ms, now + RETRY_MS),
        other => panic!("expected a wait, got {other:?}"),
    }
}

fn refuses(progress: &mut Progress, candidate: &Candidate, now: i64) {
    assert!(matches!(progress.step(candidate, now), Step::Refuse));
}

#[test]
fn one_question_runs_per_provider_and_everybody_waits_until_its_end() {
    let mut progress = Progress::default();
    let first = candidate("claude", "oauth:anthropic:example-a");
    let other = candidate("claude", "oauth:anthropic:example-b");
    asked(&mut progress, &first, NOW);
    waits(&mut progress, &first, NOW);
    waits(&mut progress, &other, NOW + 30_000);
    // The end counts from the question, not from who asks last.
    waits(&mut progress, &other, NOW + WAIT_MS - 1);
    refuses(&mut progress, &first, NOW + WAIT_MS);
    refuses(&mut progress, &other, NOW + WAIT_MS);
    // Another provider has a question of its own.
    asked(
        &mut progress,
        &candidate("codex", "chatgpt:openai:example-a"),
        NOW + 1,
    );
}

#[test]
fn after_none_the_provider_rests_for_the_stated_time_or_five_minutes() {
    for (stated, rest) in [(Some(5_400_000), 5_400_000), (None, REST_MS), (Some(0), 0)] {
        let mut progress = Progress::default();
        let candidate = candidate("claude", "a");
        let number = asked(&mut progress, &candidate, NOW);
        progress.answered("claude", number, &none(stated), NOW + 1_000);
        if rest > 0 {
            refuses(&mut progress, &candidate, NOW + 1_000);
            refuses(&mut progress, &candidate, NOW + 1_000 + rest - 1);
        }
        asked(&mut progress, &candidate, NOW + 1_000 + rest);
    }
}

#[test]
fn a_new_reading_ends_the_rest_after_none() {
    let mut progress = Progress::default();
    let mut candidate = candidate("claude", "a");
    let number = asked(&mut progress, &candidate, NOW);
    progress.answered("claude", number, &none(None), NOW + 1_000);
    refuses(&mut progress, &candidate, NOW + 2_000);
    // Other accounts say nothing about the ones that the question named.
    candidate.used = used("b", 3.0);
    refuses(&mut progress, &candidate, NOW + 3_000);
    candidate.used = used("a", 99.0);
    asked(&mut progress, &candidate, NOW + 4_000);
}

#[test]
fn after_a_use_the_wait_goes_on_and_then_the_provider_rests() {
    let mut progress = Progress::default();
    let mut candidate = candidate("claude", "a");
    let number = asked(&mut progress, &candidate, NOW);
    progress.answered("claude", number, &Answer::Used, NOW + 1_000);
    // The used reset is gone from the reading, but its account still waits.
    candidate.has_saved_reset = false;
    waits(&mut progress, &candidate, NOW + WAIT_MS - 1);
    candidate.has_saved_reset = true;
    refuses(&mut progress, &candidate, NOW + WAIT_MS);
    // The reading of the reset itself doesn't end this rest.
    candidate.used = used("a", 0.0);
    refuses(&mut progress, &candidate, NOW + WAIT_MS + REST_MS - 1);
    asked(&mut progress, &candidate, NOW + WAIT_MS + REST_MS);
}

#[test]
fn a_lost_connection_is_no_answer_and_is_asked_again_within_the_same_wait() {
    let mut progress = Progress::default();
    let candidate = candidate("claude", "a");
    let first = asked(&mut progress, &candidate, NOW);
    progress.answered("claude", first, &Answer::Lost, NOW + 100);
    waits(&mut progress, &candidate, NOW + RETRY_MS - 1);
    let second = asked(&mut progress, &candidate, NOW + RETRY_MS);
    assert_ne!(first, second);
    // An answer to the lost question says nothing about the one that runs.
    progress.answered("claude", first, &none(None), NOW + RETRY_MS + 1);
    waits(&mut progress, &candidate, NOW + RETRY_MS + 2);
    progress.answered("claude", second, &Answer::Lost, NOW + RETRY_MS + 3);
    refuses(&mut progress, &candidate, NOW + WAIT_MS);
    refuses(&mut progress, &candidate, NOW + WAIT_MS + REST_MS - 1);
    asked(&mut progress, &candidate, NOW + WAIT_MS + REST_MS);
}

#[test]
fn an_answer_after_the_end_of_the_wait_changes_nothing() {
    let mut progress = Progress::default();
    let candidate = candidate("claude", "a");
    let number = asked(&mut progress, &candidate, NOW);
    progress.answered("claude", number, &none(Some(0)), NOW + WAIT_MS);
    refuses(&mut progress, &candidate, NOW + WAIT_MS + 1);
}

#[test]
fn upkeep_waits_with_the_others_but_never_asks() {
    let mut progress = Progress::default();
    let worker = candidate("claude", "a");
    let upkeep = Candidate {
        may_ask: false,
        ..worker.clone()
    };
    refuses(&mut progress, &upkeep, NOW);
    let number = asked(&mut progress, &worker, NOW);
    waits(&mut progress, &upkeep, NOW + 1);
    progress.answered("claude", number, &Answer::Lost, NOW + 2);
    waits(&mut progress, &upkeep, NOW + RETRY_MS);
    refuses(&mut progress, &upkeep, NOW + WAIT_MS);
}

#[test]
fn without_a_saved_reset_nothing_is_asked() {
    let mut progress = Progress::default();
    let mut candidate = candidate("claude", "a");
    candidate.has_saved_reset = false;
    refuses(&mut progress, &candidate, NOW);
}

fn switched_on() -> (SavedResets, tokio::sync::mpsc::UnboundedReceiver<Asked>) {
    let resets = SavedResets::default();
    resets.observe_usage(
        &json!({"savedResetUse":{"claude":"when_work_stops","codex":"when_work_stops"}}),
    );
    let questions = resets.asker().unwrap();
    (resets, questions)
}

#[test]
fn two_providers_are_asked_in_a_row_the_second_only_after_a_no() {
    let (resets, mut questions) = switched_on();
    let order = [
        candidate("codex", "chatgpt:openai:example-a"),
        candidate("claude", "oauth:anthropic:example-a"),
    ];
    assert!(resets.wait(&order, NOW).is_some());
    let first = questions.try_recv().unwrap();
    assert_eq!(first.question.provider, "codex");
    assert!(resets.wait(&order, NOW + 5_000).is_some());
    assert!(questions.try_recv().is_err(), "the first is still running");
    resets.answer_for_test(
        &first,
        &json!({"result":{"outcome":"none","reason":"no_fitting_reset"}}),
        NOW + 6_000,
    );
    assert!(resets.wait(&order, NOW + 10_000).is_some());
    let second = questions.try_recv().unwrap();
    assert_eq!(second.question.provider, "claude");
    resets.answer_for_test(
        &second,
        &json!({"result":{"outcome":"none","reason":"declined"}}),
        NOW + 11_000,
    );
    assert_eq!(resets.wait(&order, NOW + 15_000), None);
    assert!(questions.try_recv().is_err());
}

#[test]
fn many_requests_at_once_send_one_question() {
    let (resets, mut questions) = switched_on();
    let candidate = candidate("claude", "a");
    std::thread::scope(|scope| {
        for _ in 0..32 {
            scope.spawn(|| {
                assert!(resets.wait(std::slice::from_ref(&candidate), NOW).is_some());
            });
        }
    });
    assert!(questions.try_recv().is_ok());
    assert!(questions.try_recv().is_err());
}

#[test]
fn switched_off_counts_at_once_until_the_next_usage_answer() {
    let (resets, mut questions) = switched_on();
    let candidates = [candidate("claude", "a")];
    assert!(resets.wait(&candidates, NOW).is_some());
    let asked = questions.try_recv().unwrap();
    resets.answer_for_test(
        &asked,
        &json!({"result":{"outcome":"none","reason":"switched_off"}}),
        NOW + 1_000,
    );
    assert!(!resets.used_when_work_stops("claude"));
    assert!(resets.used_when_work_stops("codex"));
    assert_eq!(resets.wait(&candidates, NOW + REST_MS * 2), None);
    resets.observe_usage(&json!({"savedResetUse":{"claude":"when_work_stops"}}));
    assert!(resets.used_when_work_stops("claude"));
    assert!(resets.wait(&candidates, NOW + REST_MS * 2).is_some());
}

#[test]
fn without_the_background_task_nothing_waits() {
    let resets = SavedResets::default();
    resets.observe_usage(&json!({"savedResetUse":{"claude":"when_work_stops"}}));
    assert_eq!(resets.wait(&[candidate("claude", "a")], NOW), None);
}
