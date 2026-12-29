use super::*;
use crate::routing_v1::describe;
use cortexkit_role_routing::{
    account_continue::BILLING_EXHAUSTED, capabilities::ACCOUNT_CONTINUE_BILLING,
};
use striatum_core::route_state_store::CredentialEntitlementFence;

mod billing_refusal_tests;
mod no_offer_tests;
mod replacement_tests;
mod run_continuity_tests;
mod spending_tests;

const RUN: &str = "fixture-billing-run";
const PAID_KEY_ERROR: &str = "the refused credential is not a known pay-per-use key";

fn principal() -> String {
    format!("reserved:{}", fixture::RUNNER_ONE)
}

async fn setup_billing(paid: bool, plan: bool, one: bool) -> (KitSubject, Route) {
    let (subject, runner) = setup(paid, one).await;
    subject.harness().edit_config(|config| {
        config["providers"][fixture::SUBSCRIPTION_PROVIDER]["subscription"] = json!(plan);
    });
    (subject, runner)
}

async fn started_billing(runner: &Route) -> Value {
    let (_, mut question) = start_continuation(runner, RUN).await;
    question["exhausted"]["limit_window"] = json!(BILLING_EXHAUSTED);
    question
}

async fn ask(runner: &Route, question: &Value) -> (FrameType, Value) {
    describe::with_candidate_capabilities(
        &[ACCOUNT_CONTINUE_BILLING],
        runner.call("route.account_for", question),
    )
    .await
}

fn answer((ty, reply): (FrameType, Value)) -> Value {
    assert_eq!(ty, FrameType::Response, "{reply}");
    reply["result"].clone()
}

fn invalid((ty, reply): (FrameType, Value), field: &str) {
    assert_eq!(ty, FrameType::Error, "{reply}");
    assert_eq!(reply["code"], "invalid_request", "{reply}");
    assert_eq!(reply["detail"]["field"], field, "{reply}");
}

fn exclusions(harness: &Harness) -> BTreeSet<String> {
    crate::account_state::snapshot(harness.store())
        .unwrap()
        .run_evidence
        .billing_exclusions(&principal(), RUN)
}

fn block(harness: &Harness, question: &Value) -> Option<CredentialEntitlementFence> {
    let credential = question["exhausted"]["credential_id"].as_str().unwrap();
    crate::account_state::snapshot(harness.store())
        .unwrap()
        .blocks
        .entitlement_fence(fixture::SUBSCRIPTION_PROVIDER, credential)
}

fn saved_question(harness: &Harness, question: &Value) -> Option<Value> {
    let selection = question["selection_id"].as_str().unwrap();
    harness
        .store()
        .account_read(|tx| tx.continuation(&principal(), selection))
        .unwrap()
        .map(|record| serde_json::from_str(&record.body_json).unwrap())
}

fn assert_no_evidence(harness: &Harness, question: &Value) {
    assert!(exclusions(harness).is_empty());
    assert_eq!(block(harness, question), None);
    assert!(saved_question(harness, question)
        .is_none_or(|saved| saved.get("routing_billing").is_none()));
}

#[tokio::test]
async fn undeclared_billing_continuation_is_an_invalid_window() {
    let (subject, runner) = setup_billing(true, false, true).await;
    let question = started_billing(&runner).await;
    let reply = describe::without_capability(
        ACCOUNT_CONTINUE_BILLING,
        runner.call("route.account_for", &question),
    )
    .await;
    invalid(reply, "exhausted.limit_window");
    assert_no_evidence(&subject.harness(), &question);
}

#[tokio::test]
async fn billing_shape_refuses_reset_evidence_credit_and_client_markers() {
    let (subject, runner) = setup_billing(true, false, true).await;
    let question = started_billing(&runner).await;
    let harness = subject.harness();
    let owner = Provider::script(&harness, running_owner(), vec![]).await;
    for (field, value) in [
        ("pool", Value::Null),
        ("resets_at_ms", Value::Null),
        ("retry_after_s", Value::Null),
        ("limit_window", json!("credit")),
        ("observed_at_ms", json!(u64::MAX)),
    ] {
        let mut malformed = question.clone();
        malformed["exhausted"][field] = value;
        invalid(
            ask(&runner, &malformed).await,
            &format!("exhausted.{field}"),
        );
    }
    let mut missing = question.clone();
    missing["exhausted"]
        .as_object_mut()
        .unwrap()
        .remove("observed_at_ms");
    invalid(ask(&runner, &missing).await, "exhausted.observed_at_ms");

    let mut forged = question.clone();
    forged["routing_billing"] =
        json!({"credential_id":question["exhausted"]["credential_id"],"block_written":true});
    invalid(ask(&runner, &forged).await, "routing_billing");
    assert!(owner.calls.lock().unwrap().is_empty());
    assert_no_evidence(&harness, &question);
    assert!(saved_question(&harness, &question).is_none());
    let reopened = spend_kit_tests::reopen_checkpoint(&harness, "forged-billing-marker");
    assert_no_evidence(&reopened, &question);
}

#[tokio::test]
async fn billing_continuation_matches_the_serving_admission_before_effects() {
    let (subject, runner) = setup_billing(true, false, true).await;
    let question = started_billing(&runner).await;
    let harness = subject.harness();
    let owner = Provider::script(&harness, running_owner(), vec![]).await;
    for (id, field, value) in [
        ("foreign-run", "run_id", json!("other-run")),
        (
            "foreign-conversation",
            "conversation_key",
            json!("other-conversation"),
        ),
        (
            "unknown-admission",
            "admission_id",
            json!("other-admission"),
        ),
        (
            "unknown-decision",
            "previous_decision_id",
            json!("other-decision"),
        ),
    ] {
        let mut mismatched = question.clone();
        mismatched["selection_id"] = json!(id);
        mismatched[field] = value;
        assert_eq!(
            answer(ask(&runner, &mismatched).await)["routing_code"],
            "unknown_decision",
            "{mismatched}"
        );
        assert_no_evidence(&harness, &mismatched);
    }
    for field in ["account", "credential_id"] {
        let mut mismatched = question.clone();
        mismatched["selection_id"] = json!(format!("foreign-{field}"));
        mismatched["exhausted"][field] = json!("some-other-key");
        assert_eq!(
            answer(ask(&runner, &mismatched).await)["routing_code"],
            "unknown_decision"
        );
        assert_no_evidence(&harness, &question);
    }
    let other_runner = harness.bind(reserved(fixture::RUNNER_TWO), None).await;
    assert_eq!(
        answer(ask(&other_runner, &question).await)["routing_code"],
        "unknown_decision"
    );
    let mut wrong_provider = question.clone();
    wrong_provider["selection_id"] = json!("wrong-provider-decision");
    let previous = question["previous_decision_id"].as_str().unwrap();
    assert_eq!(
        harness
            .store()
            .with_writer_for_test(|conn| conn.execute(
                "UPDATE account_decision SET provider='other-provider' WHERE decision_id=?1",
                [previous],
            ))
            .unwrap(),
        1
    );
    assert_eq!(
        answer(ask(&runner, &wrong_provider).await)["routing_code"],
        "unknown_decision"
    );
    assert!(owner.calls.lock().unwrap().is_empty());
    assert_no_evidence(&harness, &wrong_provider);
}

fn assert_not_pay_per_use(reply: (FrameType, Value)) {
    let reply = answer(reply);
    assert_eq!(reply["kind"], "refuse", "{reply}");
    assert_eq!(reply["routing_code"], "unknown_decision", "{reply}");
    assert_eq!(reply["detail"], PAID_KEY_ERROR, "{reply}");
}

#[tokio::test]
async fn billing_continuation_requires_stored_and_live_pay_per_use_class() {
    for (paid, plan, newly_covered) in [
        (false, true, false),
        (true, true, false),
        (true, false, true),
    ] {
        let (subject, runner) = setup_billing(paid, plan, true).await;
        let question = started_billing(&runner).await;
        let harness = subject.harness();
        if newly_covered {
            harness.edit_config(|config| {
                config["providers"][fixture::SUBSCRIPTION_PROVIDER]["subscription"] = json!(true);
            });
        }
        let owner = Provider::script(&harness, running_owner(), vec![]).await;
        assert_not_pay_per_use(ask(&runner, &question).await);
        assert_no_evidence(&harness, &question);
        assert!(owner.calls.lock().unwrap().is_empty());
    }

    for (field, value) in [
        ("auth_method", None),
        ("subscription", None),
        ("auth_method", Some("unknown")),
    ] {
        let (subject, runner) = setup_billing(true, false, true).await;
        let question = started_billing(&runner).await;
        let harness = subject.harness();
        let previous = question["previous_decision_id"].as_str().unwrap();
        let path = format!("$.continuation_input.{field}");
        let changed = harness.store().with_writer_for_test(|conn| match value {
            Some(value) => conn.execute(
                "UPDATE account_decision SET context_json=json_set(context_json,?2,?3) WHERE decision_id=?1",
                [previous, &path, value],
            ),
            None => conn.execute(
                "UPDATE account_decision SET context_json=json_remove(context_json,?2) WHERE decision_id=?1",
                [previous, &path],
            ),
        }).unwrap();
        assert_eq!(changed, 1);
        assert_not_pay_per_use(ask(&runner, &question).await);
        assert_no_evidence(&harness, &question);
    }
}

fn marker(harness: &Harness, question: &Value, wrote_block: bool) {
    let saved = saved_question(harness, question).unwrap();
    assert_eq!(
        saved["routing_billing"],
        json!({
            "credential_id": question["exhausted"]["credential_id"], "block_written": wrote_block,
        })
    );
    assert_eq!(
        exclusions(harness),
        [question["exhausted"]["credential_id"]
            .as_str()
            .unwrap()
            .to_owned()]
        .into()
    );
}

#[tokio::test]
async fn billing_hold_records_one_global_block_with_clamped_evidence() {
    let now = 1_800_000_000_000u64;
    let _clock = crate::InjectedClock::set(now);
    let (subject, runner) = setup_billing(true, false, true).await;
    let mut question = started_billing(&runner).await;
    question["exhausted"]["observed_at_ms"] = json!(now + 5_000);
    let credential = question["exhausted"]["credential_id"].as_str().unwrap();
    {
        let mut quota = crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap();
        quota
            .credential_orgs
            .insert(credential.to_owned(), "fixture-console-org".into());
        let reading = json!({
            "result":[{
                "provider":"fixture-console", "account":"fixture-console-org", "source":"vault",
                "fetchedAt":account_selection::rfc3339(now as i64),
                "spend":[{"id":"fixture-credit", "label":"Console credit", "funding":"purchased", "basis":"reported",
                    "expiresAt":account_selection::rfc3339(now as i64 + 600_000),
                    "remaining":{"minor":80, "exponent":2, "unit":"USD"}}],
            }],
            "completeProviders":["fixture-console"],
        });
        account_quota::apply_provider_reply(
            &mut quota,
            "fixture-console",
            &serde_json::to_vec(&reading).unwrap(),
            now as i64,
        )
        .unwrap();
        assert_eq!(
            account_quota::console_credit::live_total_micros(&quota, credential, now as i64),
            Some(800_000)
        );
    }
    let harness = subject.harness();
    let owner = Provider::script(&harness, running_owner(), vec![]).await;
    let held = answer(ask(&runner, &question).await);
    assert_eq!(held["kind"], "hold", "{held}");
    assert_eq!(held["routing_code"], "account_pool_exhausted", "{held}");
    assert!(held.get("until_ms").is_none(), "{held}");
    let first = block(&harness, &question).unwrap();
    assert_eq!(first.code, BILLING_EXHAUSTED);
    assert_eq!(first.observed_at_ms, now as i64);
    assert_eq!(first.console_credit_micros_at_refusal, Some(800_000));
    marker(&harness, &question, true);
    assert_eq!(answer(ask(&runner, &question).await), held);
    let _later = crate::InjectedClock::set(now + 10_000);
    question["selection_id"] = json!("another-billing-question");
    assert_eq!(answer(ask(&runner, &question).await)["kind"], "hold");
    marker(&harness, &question, false);
    assert_eq!(block(&harness, &question), Some(first));
    assert!(owner.calls.lock().unwrap().is_empty());
    let observed: Vec<String> = harness
        .store()
        .with_reader_for_test(|conn| {
            conn.prepare("SELECT kind FROM account_observation ORDER BY kind")?
                .query_map([], |row| row.get::<_, String>(0))?
                .collect()
        })
        .unwrap();
    assert_eq!(observed, ["admission_started"]);
}

async fn independent_refusal(runner: &Route, question: &Value) {
    let observed = answer(runner.call("route.account_observe", &json!({
        "kind":"credential_refused", "event_id":"fixture-independent-refusal", "admission_id": RUN,
        "provider_code": BILLING_EXHAUSTED,
    })).await);
    assert_eq!(
        observed["observation"]["bound"], true,
        "{observed}; {question}"
    );
}

#[tokio::test]
async fn billing_block_and_marker_share_the_answer_transaction() {
    for earlier_observation in [false, true] {
        let (subject, runner) = setup_billing(true, false, true).await;
        let question = started_billing(&runner).await;
        let harness = subject.harness();
        if earlier_observation {
            independent_refusal(&runner, &question).await;
        }
        let before = block(&harness, &question);
        assert_eq!(before.is_some(), earlier_observation);
        harness
            .store()
            .with_writer_for_test(|conn| {
                conn.execute_batch(
                    "CREATE TRIGGER reject_billing_answer BEFORE INSERT ON account_continue
            BEGIN
                SELECT CASE WHEN NOT EXISTS (SELECT 1 FROM block WHERE kind='credential')
                    THEN RAISE(ABORT, 'no credential block when inserting billing answer')
                    ELSE RAISE(ABORT, 'reject billing answer after credential block') END;
            END;",
                )
            })
            .unwrap();
        let (ty, failed) = ask(&runner, &question).await;
        assert_eq!(ty, FrameType::Error, "{failed}");
        assert_eq!(failed["code"], "account_selection_unavailable", "{failed}");
        assert!(
            failed
                .to_string()
                .contains("reject billing answer after credential block"),
            "{failed}"
        );
        assert_eq!(block(&harness, &question), before);
        assert!(exclusions(&harness).is_empty());
        assert!(saved_question(&harness, &question).is_none());

        harness
            .store()
            .with_writer_for_test(|conn| conn.execute_batch("DROP TRIGGER reject_billing_answer"))
            .unwrap();
        assert_eq!(answer(ask(&runner, &question).await)["kind"], "hold");
        marker(&harness, &question, !earlier_observation);
        if earlier_observation {
            assert_eq!(block(&harness, &question), before);
        }
    }
}

#[tokio::test]
async fn retired_model_billing_refusal_still_records_evidence() {
    let (subject, runner) = setup_billing(true, false, true).await;
    let question = started_billing(&runner).await;
    let observed = answer(runner.call("route.account_observe", &json!({
        "kind":"model_retired", "event_id":"fixture-retirement", "admission_id":RUN,
        "provider":fixture::SUBSCRIPTION_PROVIDER, "model":"model-c", "provider_code":"ModelDeprecated", "status":410,
    })).await);
    assert_eq!(observed["observation"]["bound"], true, "{observed}");
    let reply = answer(ask(&runner, &question).await);
    assert_eq!(reply["kind"], "refuse", "{reply}");
    assert_eq!(reply["routing_code"], "account_unservable", "{reply}");
    assert_eq!(
        reply["detail"]["reason"],
        striatum_core::REASON_DEPRECATED_UPSTREAM,
        "{reply}"
    );
    marker(&subject.harness(), &question, true);
}

#[tokio::test]
async fn billing_refusal_records_evidence_for_a_pin_but_not_unreadable_state() {
    let (subject, runner) = setup_billing(true, false, true).await;
    let harness = subject.harness();
    let mut admission = request(RUN);
    admission["requested_account"] = json!({"account_id":"account-1"});
    let admitted = answer(runner.call("route.account_for", &admission).await);
    answer(runner.call("route.account_observe", &json!({
        "event_id":"fixture-pin-started", "kind":"admission_started", "admission_id":RUN, "run_id":RUN,
    })).await);
    let mut question = json!({
        "mode":"continue", "admission_id":RUN, "run_id":RUN, "conversation_key":RUN,
        "previous_decision_id":admitted["reason"]["decision_id"], "selection_id":"fixture-unreadable-billing",
        "exhausted":{"credential_id":admitted["account"]["credential_id"], "account":admitted["account"]["account_id"],
            "limit_window":BILLING_EXHAUSTED, "observed_at_ms":crate::now_ms()},
    });
    account_selection::inject_continuation_preparation_failure(
        "fixture-unreadable-billing",
        account_selection::OpReply::typed(
            "account_unservable",
            "Stored account state cannot be read.",
            json!({"reason":"stored_state_invalid"}),
        ),
    );
    let unreadable = answer(ask(&runner, &question).await);
    assert_eq!(unreadable["kind"], "refuse", "{unreadable}");
    assert_eq!(
        unreadable["routing_code"], "account_unservable",
        "{unreadable}"
    );
    assert_eq!(
        unreadable["detail"]["reason"], "stored_state_invalid",
        "{unreadable}"
    );
    assert!(unreadable.get("until_ms").is_none(), "{unreadable}");
    assert_no_evidence(&harness, &question);

    question["selection_id"] = json!("fixture-pinned-billing");
    let pinned = answer(ask(&runner, &question).await);
    assert_eq!(pinned["kind"], "refuse", "{pinned}");
    assert_eq!(pinned["routing_code"], "pin_unavailable", "{pinned}");
    assert_eq!(pinned["detail"]["reason"], "caller_pinned", "{pinned}");
    assert!(pinned.get("until_ms").is_none(), "{pinned}");
    marker(&harness, &question, true);
}

#[tokio::test]
async fn billing_refusal_on_an_unlisted_key_keeps_the_generic_block() {
    let (subject, runner) = setup_billing(true, false, true).await;
    let mut question = started_billing(&runner).await;
    let harness = subject.harness();
    harness.credentials().lock().unwrap().apply_listing(
        &ScopedCredentialListing {
            view: "fixture-empty-listing".into(),
            ..Default::default()
        },
        crate::now_ms(),
    );
    let refusal_time = crate::now_ms() - 3_000;
    question["exhausted"]["observed_at_ms"] = json!(refusal_time);
    let reply = answer(ask(&runner, &question).await);
    assert_ne!(reply["kind"], "offer", "{reply}");
    let block = block(&harness, &question).unwrap();
    assert_eq!(block.code, "credential_refused");
    assert_eq!(block.observed_at_ms, refusal_time as i64);
    assert!(block.console_credit_micros_at_refusal.is_none());
    marker(&harness, &question, true);
}

#[tokio::test]
async fn billing_refusal_before_and_after_a_saved_offer_is_used() {
    let (subject, runner) = setup_billing(true, false, false).await;
    let original = started_billing(&runner).await;
    let harness = subject.harness();
    let mut quota = original.clone();
    quota["exhausted"]["limit_window"] = json!("five_hour");
    quota["exhausted"]["resets_at_ms"] = json!(crate::now_ms() + 300_000);
    quota["selection_id"] = json!("fixture-quota-offer");
    let offered = answer(runner.call("route.account_for", &quota).await);
    assert_eq!(offered["kind"], "offer", "{offered}");

    let mut unused = original.clone();
    unused["selection_id"] = json!("fixture-unused-offer-refused");
    unused["previous_decision_id"] = offered["decision_id"].clone();
    unused["exhausted"]["credential_id"] = offered["credential_id"].clone();
    unused["exhausted"]["account"] = offered["account"].clone();
    let rejection = answer(ask(&runner, &unused).await);
    assert_eq!(rejection["routing_code"], "unknown_decision", "{rejection}");
    assert_no_evidence(&harness, &unused);

    answer(runner.call("route.account_observe", &json!({
        "event_id":"fixture-use-quota-offer", "kind":"admission_started", "admission_id":RUN, "run_id":RUN,
        "served_account_id":offered["account"], "credential_id":offered["credential_id"],
    })).await);
    let rejection = answer(ask(&runner, &original).await);
    assert_eq!(rejection["routing_code"], "unknown_decision", "{rejection}");
    assert_no_evidence(&harness, &original);

    unused["selection_id"] = json!("fixture-used-offer-refused");
    let current = answer(ask(&runner, &unused).await);
    assert_eq!(current["kind"], "offer", "{current}");
    assert_eq!(current["credential_id"], "credential-4");
    assert_eq!(current["account"], "account-4");
    assert_ne!(
        current["credential_id"],
        original["exhausted"]["credential_id"]
    );
    assert_ne!(current["credential_id"], offered["credential_id"]);
    let db = rusqlite::Connection::open(harness.store_path()).unwrap();
    let previous: String = db
        .query_row(
            "SELECT previous_decision_id FROM account_continue WHERE decision_id=?1",
            [current["decision_id"].as_str().unwrap()],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(previous, offered["decision_id"].as_str().unwrap());
    marker(&harness, &unused, true);
}
