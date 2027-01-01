use super::{final_question_tests::*, *};

const SIX_MINUTES_MS: u64 = 6 * 60_000;

fn changes(harness: &Harness) -> u64 {
    harness
        .store()
        .with_writer_for_test(|conn| Ok(conn.total_changes()))
        .unwrap()
}

fn call_lines() -> Vec<Value> {
    crate::take_operator_infos()
        .iter()
        .filter_map(|line| line.strip_prefix("routing account call "))
        .map(|body| serde_json::from_str(body).unwrap())
        .collect()
}

#[tokio::test]
async fn ordinary_pending_repeats_do_not_write() {
    for caller_bearing in [false, true] {
        repeat_pending(caller_bearing, false).await;
    }
}

#[tokio::test]
async fn final_pending_repeats_only_refresh_periodically() {
    for caller_bearing in [false, true] {
        repeat_pending(caller_bearing, true).await;
    }
}

/// Read the same keys and runner lists again at the injected time. Each call
/// would wait two seconds for a fresh one of a list that has lapsed.
fn relist(harness: &Harness) {
    harness.refresh_catalog_fixture_serves(&fixture::continue_catalog());
    let shared = harness.credentials();
    let mut credentials = shared.lock().unwrap();
    let keys = credentials.listed_credentials().to_vec();
    credentials.apply_listing(
        &ScopedCredentialListing {
            view: "fixture".into(),
            credentials: keys,
            ..Default::default()
        },
        crate::now_ms(),
    );
}

async fn repeat_pending(caller_bearing: bool, search: bool) {
    let now = crate::now_ms();
    let _clock = crate::InjectedClock::set(now);
    let (subject, runner) = computer_pair().await;
    let harness = subject.harness();
    let params = on_account_surface(request(ID), caller_bearing);
    let mut limit = own_limit(A)["limit"].clone();
    limit["resets_at_ms"] = json!(EXPIRES);
    let pending = json!({"decision":"pending", "limit":limit, "card_id":"fixture-repeat-card"});
    let mut warm_up = allow();
    warm_up["hold_id"] = json!("fixture-earlier-hold");
    let mut prior = vec![warm_up, json!({"released":true})];
    if search {
        prior.extend([own_limit(A), own_limit(B)]);
    }
    let owner = Provider::register(
        &harness,
        unused_release_owner(strict_owner()),
        prior
            .iter()
            .cloned()
            .chain(std::iter::repeat_n(pending.clone(), 81))
            .map(Some)
            .collect(),
    )
    .await;
    // On an empty store, the allocator's probe inserts a conversation salt
    // and rolls it back. SQLite counts that INSERT even though it never commits.
    let warmup = on_account_surface(request("fixture-earlier-admission"), caller_bearing);
    let (frame, granted) = runner.call("route.account_for", &warmup).await;
    assert_eq!(frame, FrameType::Response, "{granted}");
    let (frame, released) = runner
        .call(
            "route.account_release",
            &json!({"admission_id":"fixture-earlier-admission"}),
        )
        .await;
    assert_eq!(frame, FrameType::Response, "{released}");
    assert_eq!(released["result"]["release"]["released"], true);
    let _ = call_lines();
    let waited = runner.call("route.account_for", &params).await;
    assert_eq!(waited.0, FrameType::Error, "{}", waited.1);
    assert_eq!(waited.1["detail"]["card_id"], "fixture-repeat-card");
    assert_eq!(record(&harness, ID).is_some(), search);
    let first = call_lines();
    assert_eq!(first.len(), 1, "{first:?}");
    assert_eq!(first[0]["outcome"], "refused");
    assert_eq!(first[0]["code"], waited.1["code"]);

    for (offset, changed_rows) in [(0, 0), (SIX_MINUTES_MS, u64::from(search))] {
        let _phase_clock = crate::InjectedClock::set(now + offset);
        relist(&harness);
        let before = changes(&harness);
        for poll in 0..30 {
            let _poll_clock = crate::InjectedClock::set(now + offset + poll * 2_000);
            assert_eq!(runner.call("route.account_for", &params).await, waited);
        }
        let changed = changes(&harness) - before;
        assert_eq!(changed, changed_rows, "polls at +{offset} ms");
        if search {
            assert_eq!(
                record(&harness, ID).unwrap().record.outstanding.sent_at_ms,
                now + offset
            );
        }
        let logs = call_lines();
        if offset == 0 {
            assert!(logs.is_empty(), "{logs:?}");
        } else {
            assert_eq!(logs.len(), 1, "{logs:?}");
            assert_eq!(logs[0]["suppressed"], 30);
        }
    }

    for step in 2..=21 {
        let _poll_clock = crate::InjectedClock::set(now + step * SIX_MINUTES_MS);
        relist(&harness);
        assert_eq!(runner.call("route.account_for", &params).await, waited);
    }
    let calls = owner.calls.lock().unwrap();
    let sent = calls[prior.len()].clone();
    assert_eq!(calls.len(), prior.len() + 81);
    assert!(calls[prior.len()..].iter().all(|call| *call == sent));
    drop(calls);

    let _restart_clock = crate::InjectedClock::set(now + 21 * SIX_MINUTES_MS + 2_000);
    let (fresh, runner) = reopen(&harness).await;
    let restored = fresh.harness();
    if search {
        assert_eq!(
            crate::account_writer::prune_key_searches(
                restored.store(),
                crate::now_ms() as i64 + 1,
                8
            )
            .unwrap(),
            0
        );
        assert!(record(&restored, ID).is_some());
    }
    let _ = call_lines();
    let owner = Provider::register(
        &restored,
        unused_release_owner(strict_owner()),
        vec![Some(pending), Some(allow())],
    )
    .await;
    assert_eq!(runner.call("route.account_for", &params).await, waited);
    let grant = runner.call("route.account_for", &params).await;
    assert_eq!(grant.0, FrameType::Response, "{}", grant.1);
    assert_eq!(grant.1["result"]["account"]["credential_id"], A);
    assert_eq!(runner.call("route.account_for", &params).await, grant);
    let calls = owner.calls.lock().unwrap();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0], calls[1]);
    if search {
        assert_eq!(calls[0], sent);
    }
    let logs = call_lines();
    assert_eq!(logs.len(), 3, "{logs:?}");
    assert_eq!(logs[0]["outcome"], "refused");
    assert_eq!(logs[1]["outcome"], "granted");
    assert_eq!(logs[2]["outcome"], "granted");
}

#[tokio::test]
async fn changed_pending_answers_still_take_effect_immediately() {
    for (caller_bearing, search) in [(false, false), (true, false), (false, true), (true, true)] {
        let _clock = crate::InjectedClock::set(crate::now_ms());
        let (subject, runner) = computer_pair().await;
        let harness = subject.harness();
        let limit = own_limit(A)["limit"].clone();
        let first = json!({"decision":"pending", "limit":limit, "card_id":"fixture-first-card"});
        let mut raised = first.clone();
        raised["limit"]["limit_nanos"] = json!(101);
        let mut new_card = raised.clone();
        new_card["card_id"] = json!("fixture-new-card");
        let mut replies = if search {
            vec![own_limit(A), own_limit(B)]
        } else {
            vec![]
        };
        replies.extend([first, raised, new_card]);
        let owner = Provider::register(
            &harness,
            strict_owner(),
            replies.into_iter().map(Some).collect(),
        )
        .await;
        let params = on_account_surface(request(ID), caller_bearing);
        let _ = call_lines();
        for (card, limit) in [
            ("fixture-first-card", 100),
            ("fixture-first-card", 101),
            ("fixture-new-card", 101),
        ] {
            let (ty, response) = runner.call("route.account_for", &params).await;
            assert_eq!(ty, FrameType::Error, "{response}");
            assert_eq!(response["detail"]["card_id"], card);
            assert_eq!(response["detail"]["limit"]["limit_nanos"], limit);
            let logs = call_lines();
            assert_eq!(logs.len(), 1, "{logs:?}");
            let saved = harness
                .store()
                .account_read(|tx| tx.load_spending_records())
                .unwrap();
            assert!(saved.approvals().values().any(|row| row.key.card_id == card
                && row.key.issuer == BUDGET_MODULE
                && !row.resolved));
        }
        drop(owner);
        let mut replacement = strict_owner();
        replacement[0]["module_id"] = json!("fixture-replacement-owner");
        let unrelated = Provider::script(&harness, replacement, vec![]).await;
        let (ty, response) = runner.call("route.account_for", &params).await;
        assert_eq!(ty, FrameType::Error, "{response}");
        assert!(unrelated.calls.lock().unwrap().is_empty());
        no_admission(&subject, ID);
    }
}
