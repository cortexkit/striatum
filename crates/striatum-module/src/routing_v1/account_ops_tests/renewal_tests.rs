use super::fork_tests::{fixture, parent, MODEL, PARENT};
use super::*;
use cortexkit_claustrum_client::ScopedCredentialListing;

fn renewal(id: &str, running: &Value) -> Value {
    json!({"provider":"anthropic", "model":MODEL, "conversation_key":"parent",
        "admission_id":id, "mode":"renew",
        "expected_pin":{"id":running["pin"]["id"], "generation":running["pin"]["generation"]}})
}

/// The same request as a new one, to show that the block is really there.
fn another(id: &str) -> Value {
    json!({"provider":"anthropic", "model":MODEL, "conversation_key":id, "admission_id":id})
}

async fn report(runner: &Route, extra: Value) {
    let mut body = json!({"admission_id":"parent", "event_id":"block", "observed_at_ms":NOW});
    body.as_object_mut()
        .unwrap()
        .extend(extra.as_object().unwrap().clone());
    response(&runner.call("route.account_observe", &body).await);
}

fn assert_kept(reply: &(FrameType, Value), running: &Value) {
    let kept = response(reply);
    assert_eq!(kept["account"], running["account"]);
    assert_eq!(kept["pin"]["id"], running["pin"]["id"]);
    assert_eq!(kept["pin"]["generation"], running["pin"]["generation"]);
}

#[tokio::test]
async fn a_renewal_stays_on_a_blocked_account() {
    for block in [
        json!({"kind":"account_limit_exhausted", "limit_window":"five_hour",
            "resets_at_ms":NOW+3_600_000, "resets_at_source":"header"}),
        json!({"kind":"transient_backoff", "retry_at_ms":NOW+60_000,
            "provider_code":"overloaded"}),
        json!({"kind":"credential_refused", "provider_code":"billing_exhausted"}),
        json!({"kind":"model_retired", "provider":"anthropic", "model":MODEL,
            "provider_code":"ModelDeprecated", "status":410}),
    ] {
        let _clock = crate::InjectedClock::set(NOW);
        let (harness, _) = fixture();
        let runner = harness.bind(reserved("class-runner"), None).await;
        let running = parent(&runner).await;
        report(&runner, block.clone()).await;

        let new = runner.call("route.account_for", &another("new")).await;
        assert_ne!(
            new.1["result"]["account"]["credential_id"], PARENT,
            "{block}"
        );
        let first = runner
            .call("route.account_for", &renewal("parent/renew/1", &running))
            .await;
        assert_kept(&first, &running);
        crate::account_state::assert_published_equals_fresh_load(harness.store(), "renewed");
    }
}

/// Every request goes to the first account of a fixed order. Running work must
/// not be counted there after the order changed.
#[tokio::test]
async fn a_renewal_ignores_the_order_of_accounts() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, _) = fixture();
    let runner = harness.bind(reserved("class-runner"), None).await;
    let running = parent(&runner).await;
    harness.edit_config(|config| {
        config["providers"]["anthropic"]["accounts"] =
            json!({"strategy":"ordered", "order":["oauth:anthropic:carol"]});
    });
    let new = runner.call("route.account_for", &another("new")).await;
    assert_eq!(
        response(&new)["account"]["account_id"],
        "oauth:anthropic:carol"
    );
    let reply = runner
        .call("route.account_for", &renewal("parent/renew/1", &running))
        .await;
    assert_kept(&reply, &running);
}

#[tokio::test]
async fn a_renewal_is_refused_when_its_login_is_gone() {
    let _clock = crate::InjectedClock::set(NOW);
    for signed_out in [false, true] {
        let (harness, mut credentials) = fixture();
        let runner = harness.bind(reserved("class-runner"), None).await;
        let running = parent(&runner).await;
        let mut rows = credentials.listed_credentials().to_vec();
        if signed_out {
            rows.iter_mut().find(|row| row.id == PARENT).unwrap().state = "needs_reauth".into();
        } else {
            rows.retain(|row| row.id != PARENT);
        }
        credentials.apply_listing(
            &ScopedCredentialListing {
                view: "without-login".into(),
                credentials: rows,
                ..Default::default()
            },
            NOW,
        );
        harness.set_credentials(credentials);
        let reply = runner
            .call("route.account_for", &renewal("parent/renew/1", &running))
            .await;
        assert_eq!(reply.0, FrameType::Error, "{}", reply.1);
        assert_eq!(reply.1["code"], "auth_required", "{}", reply.1);
    }
}

/// The vault can hold two logins of one account, for example after somebody
/// signed in again. Whatever became of the other one, the login in use counts.
#[tokio::test]
async fn a_renewal_keeps_its_login_beside_another_one_of_the_same_account() {
    let _clock = crate::InjectedClock::set(NOW);
    for other_state in ["needs_reauth", "active"] {
        let (harness, mut credentials) = fixture();
        let runner = harness.bind(reserved("class-runner"), None).await;
        let running = parent(&runner).await;
        let mut rows = credentials.listed_credentials().to_vec();
        let mut other = rows.iter().find(|row| row.id == PARENT).unwrap().clone();
        other.id = "oauth:anthropic:aaa".into();
        other.state = other_state.into();
        rows.insert(0, other);
        credentials.apply_listing(
            &ScopedCredentialListing {
                view: "two-logins".into(),
                credentials: rows,
                ..Default::default()
            },
            NOW,
        );
        harness.set_credentials(credentials);
        let reply = runner
            .call("route.account_for", &renewal("parent/renew/1", &running))
            .await;
        assert_kept(&reply, &running);
    }
}

async fn finish(runner: &Route) {
    response(
        &runner
            .call(
                "route.account_observe",
                &json!({"admission_id":"parent", "event_id":"end", "kind":"run_finished"}),
            )
            .await,
    );
}

/// Once its run has ended, a renewal is no way past what stops a new request.
/// It still never answers another account.
#[tokio::test]
async fn a_renewal_of_a_finished_run_follows_the_rules_of_a_new_request() {
    for (block, code, until) in [
        (
            json!({"kind":"account_limit_exhausted", "limit_window":"five_hour",
                "resets_at_ms":NOW+3_600_000, "resets_at_source":"header"}),
            "account_pool_exhausted",
            true,
        ),
        (
            json!({"kind":"transient_backoff", "retry_at_ms":NOW+1_800_000,
                "provider_code":"overloaded"}),
            "account_pool_exhausted",
            true,
        ),
        (
            json!({"kind":"credential_refused", "provider_code":"billing_exhausted"}),
            "account_pool_exhausted",
            true,
        ),
        (
            json!({"kind":"model_retired", "provider":"anthropic", "model":MODEL,
                "provider_code":"ModelDeprecated", "status":410}),
            "account_unservable",
            false,
        ),
    ] {
        let _clock = crate::InjectedClock::set(NOW);
        let (harness, _) = fixture();
        let runner = harness.bind(reserved("class-runner"), None).await;
        let running = parent(&runner).await;
        report(&runner, block.clone()).await;
        finish(&runner).await;
        let reply = runner
            .call("route.account_for", &renewal("next-turn", &running))
            .await;
        assert_eq!(reply.0, FrameType::Error, "{block}: {}", reply.1);
        assert_eq!(reply.1["code"], code, "{block}: {}", reply.1);
        assert_eq!(
            reply.1["detail"]["reset_at_ms"].as_u64().is_some(),
            until,
            "{block}: {}",
            reply.1
        );
        // A refused renewal leaves the conversation where it was.
        let _open = crate::InjectedClock::set(NOW + 1);
        crate::account_state::assert_published_equals_fresh_load(harness.store(), "refused");
    }
}

/// The run ends after the renewal was judged to extend it, just before the
/// renewal's turn in the writer. The renewal is then judged once more, like one
/// that was sent after the end.
#[tokio::test]
async fn a_renewal_whose_run_ends_meanwhile_follows_the_rules_of_a_new_request() {
    for (block, code) in [
        (
            json!({"kind":"account_limit_exhausted", "limit_window":"five_hour",
                "resets_at_ms":NOW+3_600_000, "resets_at_source":"header"}),
            Some("account_pool_exhausted"),
        ),
        (
            json!({"kind":"model_retired", "provider":"anthropic", "model":MODEL,
                "provider_code":"ModelDeprecated", "status":410}),
            Some("account_unservable"),
        ),
        // Nothing is wrong with the account.
        (json!({"kind":"attempt"}), None),
    ] {
        let _clock = crate::InjectedClock::set(NOW);
        let (harness, _) = fixture();
        let runner = harness.bind(reserved("class-runner"), None).await;
        let running = parent(&runner).await;
        report(&runner, block.clone()).await;
        let ending = harness.clone();
        crate::account_selection::admission::after_roster_prepared("meanwhile", move || {
            crate::account_writer::execute(
                ending.store(),
                striatum_store::AccountCommandKind::Repair,
                |tx| {
                    let principal = "reserved:class-runner";
                    let run = tx.admission(principal, "parent")?.unwrap();
                    let ended = tx.finish_run(principal, &run, Some("head-run"), NOW as i64)?;
                    assert!(ended.is_some());
                    Ok(())
                },
            )
            .unwrap();
        });
        let granted = || {
            crate::account_state::snapshot(harness.store())
                .unwrap()
                .admissions
                .open_admission("reserved:class-runner", "meanwhile")
                .is_some()
        };
        let reply = runner
            .call("route.account_for", &renewal("meanwhile", &running))
            .await;
        match code {
            Some(code) => {
                assert_eq!(reply.0, FrameType::Error, "{block}: {}", reply.1);
                assert_eq!(reply.1["code"], code, "{block}: {}", reply.1);
            }
            None => {
                assert_kept(&reply, &running);
                let repeated = runner
                    .call("route.account_for", &renewal("meanwhile", &running))
                    .await;
                assert_eq!(repeated.1, reply.1);
            }
        }
        assert_eq!(granted(), code.is_none(), "{block}");
        let _open = crate::InjectedClock::set(NOW + 1);
        crate::account_state::assert_published_equals_fresh_load(harness.store(), "meanwhile");
    }
}

#[tokio::test]
async fn a_renewal_of_a_finished_run_is_granted_on_a_healthy_account() {
    let _clock = crate::InjectedClock::set(NOW);
    for strategy in ["", "ordered", "round_robin"] {
        let (harness, _) = fixture();
        let runner = harness.bind(reserved("class-runner"), None).await;
        let running = parent(&runner).await;
        if !strategy.is_empty() {
            harness.edit_config(|config| {
                config["providers"]["anthropic"]["accounts"] =
                    json!({"strategy":strategy, "order":["oauth:anthropic:carol"]});
            });
        }
        finish(&runner).await;
        for id in ["parent/renew/1", "parent/renew/2"] {
            let reply = runner
                .call("route.account_for", &renewal(id, &running))
                .await;
            assert_kept(&reply, &running);
        }
        crate::account_state::assert_published_equals_fresh_load(harness.store(), "renewed");
    }
}

/// The renewals of a finished run are no sign that it goes on.
#[tokio::test]
async fn granted_renewals_dont_bring_a_finished_run_back() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, _) = fixture();
    let runner = harness.bind(reserved("class-runner"), None).await;
    let running = parent(&runner).await;
    finish(&runner).await;
    let granted = runner
        .call("route.account_for", &renewal("parent/renew/1", &running))
        .await;
    assert_kept(&granted, &running);
    report(
        &runner,
        json!({"kind":"account_limit_exhausted", "limit_window":"five_hour",
            "resets_at_ms":NOW+3_600_000, "resets_at_source":"header"}),
    )
    .await;
    let reply = runner
        .call("route.account_for", &renewal("parent/renew/2", &running))
        .await;
    assert_eq!(reply.0, FrameType::Error, "{}", reply.1);
    assert_eq!(reply.1["code"], "account_pool_exhausted", "{}", reply.1);
}

/// The runner's list leaves the pin's login out, as it could for a new request.
/// The renewal is refused, although another login on the list has room.
#[tokio::test]
async fn a_renewal_of_a_finished_run_obeys_the_runners_list_and_never_moves() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, _) = fixture();
    let runner = harness.bind(reserved("class-runner"), None).await;
    let running = parent(&runner).await;
    finish(&runner).await;
    let mut request = renewal("next-turn", &running);
    request["candidates"] = json!({"view_digest":"others", "accounts":[
        {"account_id":"oauth:anthropic:alice", "credential_id":"oauth:anthropic:alice"}]});
    let reply = runner.call("route.account_for", &request).await;
    assert_eq!(reply.0, FrameType::Error, "{}", reply.1);
    assert_eq!(
        reply.1["code"], "account_selection_unavailable",
        "{}",
        reply.1
    );
}
