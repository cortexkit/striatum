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
