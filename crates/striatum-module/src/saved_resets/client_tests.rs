//! The bytes on the wire against `insula`'s samples.

use super::client::answer;
use super::*;
use crate::quota_consumer::QuotaConsumerError;

macro_rules! sample {
    ($name:literal) => {
        serde_json::from_str::<Value>(include_str!(concat!(
            "../../fixtures/insula-saved-reset-v1/",
            $name,
            ".json"
        )))
        .unwrap()
    };
}

fn question(provider: &str, accounts: &[&str], windows: &[&str]) -> Question {
    let owned = |ids: &[&str]| ids.iter().map(|id| (*id).to_owned()).collect();
    Question {
        provider: provider.into(),
        credential_refs: owned(accounts),
        model_window_ids: owned(windows),
    }
}

#[test]
fn the_question_is_the_contracts() {
    assert_eq!(
        question(
            "claude",
            &["oauth:anthropic", "oauth:anthropic:second"],
            &["seven_day_opus"],
        )
        .body(),
        sample!("question-model-windows")
    );
    assert_eq!(
        question(
            "claude",
            &["oauth:anthropic", "oauth:anthropic:second"],
            &[]
        )
        .body(),
        sample!("question")
    );
}

#[test]
fn the_question_stays_within_the_contracts_bounds() {
    let ids: Vec<_> = (0..70).map(|id| id.to_string()).collect();
    let ids: Vec<_> = ids.iter().map(String::as_str).collect();
    let body = question("claude", &ids, &ids).body();
    assert_eq!(
        body["params"]["credential_refs"].as_array().unwrap().len(),
        64
    );
    assert_eq!(
        body["params"]["model_window_ids"].as_array().unwrap().len(),
        16
    );
}

#[test]
fn every_sample_answer_is_read() {
    let none = |reason: &str, retry_after_ms| Answer::None {
        reason: reason.into(),
        retry_after_ms,
    };
    for (sample, expected) in [
        (sample!("answer-used-claude"), Answer::Used),
        (sample!("answer-used-codex"), Answer::Used),
        (
            sample!("answer-none-comes_back_soon"),
            none("comes_back_soon", Some(5_400_000)),
        ),
        (
            sample!("answer-none-recently_used"),
            none("recently_used", Some(480_000)),
        ),
        (
            sample!("answer-none-switched_off"),
            none("switched_off", None),
        ),
        (
            sample!("answer-none-account_has_room"),
            none("account_has_room", None),
        ),
        (sample!("answer-none-declined"), none("declined", None)),
        (sample!("answer-none-failed"), none("failed", None)),
        (sample!("answer-none-in_doubt"), none("in_doubt", None)),
        (
            sample!("answer-none-no_fitting_reset"),
            none("no_fitting_reset", None),
        ),
        (
            sample!("answer-none-reading_unknown"),
            none("reading_unknown", None),
        ),
        (
            sample!("answer-none-reset_time_unknown"),
            none("reset_time_unknown", None),
        ),
        (
            json!({"result":{"outcome":"none","reason":"some_future_reason"}}),
            none("some_future_reason", None),
        ),
        (
            json!({"result":{"outcome":"some_future_outcome"}}),
            none("failed", None),
        ),
        (sample!("error-forbidden"), none("failed", None)),
    ] {
        assert_eq!(answer(Ok(serde_json::to_vec(&sample).unwrap())), expected);
    }
    assert_eq!(
        answer(Err(QuotaConsumerError::Refused {
            message: "forbidden".into(),
            code: "forbidden".into(),
        })),
        none("failed", None)
    );
}

#[test]
fn a_broken_connection_is_no_answer() {
    for error in [
        QuotaConsumerError::Transport("closed".into()),
        QuotaConsumerError::Message("connect".into()),
        QuotaConsumerError::Route("route.open".into()),
        QuotaConsumerError::ModuleAbsent("insula".into()),
    ] {
        assert_eq!(answer(Err(error)), Answer::Lost);
    }
}

#[tokio::test]
async fn a_dead_service_is_no_answer() {
    let missing = cortexkit_test_support::scratch_root().join("no-connection-file.json");
    let asked = question("claude", &["a"], &[]);
    assert_eq!(super::client::ask(&missing, &asked).await, Answer::Lost);
}

#[test]
fn saved_reset_use_is_read_from_usage() {
    let resets = SavedResets::default();
    let use_of = |claude: &str| json!({"result":[],"savedResetUse":{"claude":claude}});
    for (sample, claude, codex) in [
        (sample!("usage-get-each-its-own"), true, false),
        (sample!("usage-get-by-hand"), false, false),
        (sample!("usage-get-each-its-own"), true, false),
        (use_of("some_future_value"), false, false),
        (sample!("usage-get-each-its-own"), true, false),
        (sample!("usage-get-without-member"), false, false),
    ] {
        resets.observe_usage(&sample);
        assert_eq!(resets.used_when_work_stops("claude"), claude, "{sample}");
        assert_eq!(resets.used_when_work_stops("codex"), codex, "{sample}");
        assert!(!resets.used_when_work_stops("gemini"));
    }
}
