use super::super::wait_answer_tests::{assert_wait, capable, opted_in, tracked};
use super::*;

const REPLACEMENT: &str = "fixture-moved-budget-owner";

async fn tracker_as(subject: &KitSubject, module: &str, answers: Vec<Reply>) -> (Provider, Value) {
    let mut list = capable();
    list[0]["module_id"] = json!(module);
    let tracker =
        Provider::script_tracking_bindings(&subject.harness(), list.clone(), answers).await;
    (tracker, list)
}

async fn reopen(subject: &KitSubject, one: bool) -> (KitSubject, Route) {
    let copy = super::super::spend_kit_tests::copy_checkpoint(&subject.harness(), "bound-approval");
    let reopened = Harness::from_template("bound-approval", &copy.join("store.db"));
    let (fresh, legacy) = setup_with_harness(reopened, true, one).await;
    let harness = fresh.harness();
    harness.credentials().lock().unwrap().spending_tracker =
        crate::routing_v1::budget::Budget::restore(harness.store()).unwrap();
    (fresh, legacy)
}

fn assert_issuer_refusal((ty, answer): (FrameType, Value)) {
    assert_eq!(ty, FrameType::Error, "{answer}");
    assert_eq!(answer["code"], "account_selection_unavailable", "{answer}");
    assert_eq!(
        answer["detail"]["cause"], "spending_owner_changed",
        "{answer}"
    );
}

#[tokio::test]
async fn approval_without_a_hold_binds_renewal_and_both_reassignments_after_reopen() {
    for form in [None, Some(Reassign), Some(CallerBearing)] {
        let (subject, _) = setup(true, false).await;
        let runner = opted_in(&subject, true).await;
        let (issuer, _) = tracker_as(
            &subject,
            BUDGET_MODULE,
            vec![Reply::Now(no_hold()), Reply::Now(card())],
        )
        .await;
        let params = match form {
            Some(form) => start(&runner, form).await.1,
            None => under_pin("fixture-bound-renewal", "renew", &started(&runner).await),
        };
        let mode = form.unwrap_or(Reassign);
        let id = params["admission_id"].as_str().unwrap();
        assert_eq!(
            refused(&runner, mode, &params).await["card_id"],
            "fixture-card"
        );
        let sent = calls(&issuer);
        assert_eq!(sent.len(), 2);
        assert_eq!(sent[1]["params"]["request_id"], RUN);

        let (fresh, _) = reopen(&subject, false).await;
        let runner = opted_in(&fresh, true).await;
        let (other, _) = tracker_as(&fresh, REPLACEMENT, vec![]).await;
        assert_wait(runner.call("route.account_for", &params).await);
        no_admission(&fresh, id);
        assert!(calls(&other).is_empty());

        let replies = match form {
            Some(_) => vec![Reply::Now(no_hold()), Reply::Now(allow())],
            None => vec![Reply::Now(allow())],
        };
        let (same, _) = tracker_as(&fresh, BUDGET_MODULE, replies).await;
        assert_eq!(
            granted(&runner, mode, &params).await["budget_hold"]["owner"],
            BUDGET_MODULE
        );
        assert_eq!(calls(&same)[0]["params"]["request_id"], RUN);
    }
}

#[tokio::test]
async fn in_flight_other_issuer_cannot_grant_and_its_card_creates_a_conflict() {
    let _held_replies = HeldReplyTimeout::extend();
    for opens_card in [false, true] {
        let _clock = crate::InjectedClock::set(EXPIRES - 1);
        let (subject, runner) = setup(true, true).await;
        let (issuer, modules) = tracker_as(
            &subject,
            BUDGET_MODULE,
            vec![
                Reply::Now(no_hold()),
                Reply::Now(card()),
                Reply::Now(no_hold()),
            ],
        )
        .await;
        let started = started(&runner).await;
        assert!(started["budget_hold"].is_null());
        let (answer_other, in_flight) = tokio::sync::oneshot::channel();
        let (other, replacement) = tracker_as(
            &subject,
            REPLACEMENT,
            vec![
                Reply::Wait(in_flight),
                Reply::Now(json!({"withdrawn":true})),
            ],
        )
        .await;
        let pinned = |id| under_pin(id, "renew", &started);
        let other_id = "fixture-flight-other-renewal";
        let other_params = pinned(other_id);
        let (result, ()) = tokio::join!(runner.call("route.account_for", &other_params), async {
            tokio::time::timeout(Duration::from_secs(30), other.received.notified())
                .await
                .unwrap();
            tracked(&subject).observe_catalog(&modules, Some(true), &issuer.consumer);
            let first = pinned("fixture-opening-renewal");
            assert_eq!(
                refused(&runner, Reassign, &first).await["card_id"],
                "fixture-card"
            );
            let answer = if opens_card {
                json!({"decision":"pending", "limit":limit(), "card_id":"fixture-other-card"})
            } else {
                no_hold()
            };
            answer_other.send(answer).unwrap();
        });
        assert_issuer_refusal(result);
        no_admission(&subject, other_id);
        let check = pinned("fixture-checking-renewal");
        let _later = crate::InjectedClock::set(EXPIRES + 1);

        if opens_card {
            assert_issuer_refusal(runner.call("route.account_for", &check).await);
            assert_eq!(calls(&issuer).len(), 2);
            tracked(&subject).observe_catalog(&replacement, Some(true), &other.consumer);
            assert_issuer_refusal(runner.call("route.account_for", &check).await);
            assert_eq!(calls(&other).len(), 1);
            no_admission(&subject, "fixture-checking-renewal");

            let (ty, answer) = runner
                .call("route.account_release", &json!({"admission_id":other_id}))
                .await;
            assert_eq!(ty, FrameType::Response, "{answer}");
            assert_eq!(answer["result"]["release"]["released"], true, "{answer}");
            assert_eq!(
                calls(&other)[1],
                json!({"method":"budget.withdraw","params":{"request_id":RUN}})
            );
            tracked(&subject).observe_catalog(&modules, Some(true), &issuer.consumer);
        }
        granted(&runner, Reassign, &check).await;
        assert_eq!(calls(&issuer).len(), 3);
    }
}

#[tokio::test]
async fn reopened_approval_vetoes_silence_absence_and_direct_allocation_with_last_word_none() {
    let (subject, runner) = setup(true, true).await;
    let (issuer, _) = tracker_as(&subject, BUDGET_MODULE, vec![Reply::Now(card())]).await;
    let id = "fixture-bound-admission";
    let params = request(id);
    assert_eq!(
        refused(&runner, Reassign, &params).await["card_id"],
        "fixture-card"
    );
    assert_eq!(calls(&issuer).len(), 1);
    let harness = subject.harness();
    harness
        .store()
        .put_model_spend_state(&striatum_store::ModelSpendState {
            catalog: Some(striatum_store::ModelSpendCatalog::LimitsKnown),
            owner_module_id: Some(BUDGET_MODULE.into()),
            limits: striatum_store::ModelSpendLimits::None,
            multiple_owners: false,
        })
        .unwrap();

    let (fresh, legacy) = reopen(&subject, true).await;
    let wait = opted_in(&fresh, true).await;
    let (same, modules) = tracker_as(&fresh, BUDGET_MODULE, vec![SILENT, SILENT]).await;
    assert!(tracked(&fresh).may_go_on_without_verdict());
    assert_wait(wait.call("route.account_for", &params).await);
    assert_issuer_refusal(legacy.call("route.account_for", &params).await);
    assert_eq!(calls(&same).len(), 2);

    let mut stopped = modules;
    stopped[0]["state"] = json!("stopped");
    tracked(&fresh).observe_catalog(&stopped, Some(true), &same.consumer);
    assert!(tracked(&fresh).may_go_on_without_verdict());
    assert_wait(wait.call("route.account_for", &params).await);
    assert_issuer_refusal(legacy.call("route.account_for", &params).await);
    fresh
        .harness()
        .credentials()
        .lock()
        .unwrap()
        .connection_file_path = None;
    assert_wait(wait.call("route.account_for", &params).await);
    assert_issuer_refusal(legacy.call("route.account_for", &params).await);
    let mut bearing = params.clone();
    bearing["caller"] = json!({"runner":fixture::RUNNER_ONE});
    assert_issuer_refusal(legacy.call("route.account_for", &bearing).await);
    assert_eq!(calls(&same).len(), 2);
    no_admission(&fresh, id);
}

#[tokio::test]
async fn a_session_resumes_its_restored_card_only_at_its_issuer() {
    const HOST: &str = "fixture-approval-host";
    async fn session(subject: &KitSubject, reference: &str) -> Route {
        crate::routing_v1::consumers::replace_catalog(&json!([{
            "module_id":HOST, "nonce_verified":true, "provides":["agent-host/v1"]
        }]));
        let harness = subject.harness();
        let channel = harness.reserve_channel();
        harness
            .bind_frame(
                json!({
                    "op":"route.bind", "route_channel":channel, "epoch":1,
                    "target":{"kind":"management_surface","module_id":DEFAULT_MODULE_ID},
                    "identity":{"project_root":cortexkit_test_support::scratch_root(),
                        "harness":"approval-session", "session":format!("session-{channel}")},
                    "principal":reserved("fixture-relay"),
                    "scope":{"owner":reserved(HOST),"ref":reference,"scope_epoch":1,
                        "kind":"head","owner_authorized":true}
                }),
                channel,
                1,
            )
            .await
    }

    let (subject, _) = setup(true, true).await;
    let runner = session(&subject, "fixture-bound-session").await;
    let id = "fixture-shared-public-id";
    let params = request(id);
    let (issuer, _) = tracker_as(&subject, BUDGET_MODULE, vec![Reply::Now(card())]).await;
    assert_eq!(
        refused(&runner, Reassign, &params).await["card_id"],
        "fixture-card"
    );
    assert_eq!(calls(&issuer)[0]["params"]["request_id"], id);

    let (fresh, _) = reopen(&subject, true).await;
    let runner = session(&fresh, "fixture-bound-session").await;
    let neighbor = session(&fresh, "fixture-other-session").await;
    let (other, _) = tracker_as(&fresh, REPLACEMENT, vec![Reply::Now(no_hold())]).await;
    assert_issuer_refusal(runner.call("route.account_for", &params).await);
    assert!(calls(&other).is_empty());
    granted(&neighbor, Reassign, &params).await;
    assert_eq!(calls(&other)[0]["params"]["request_id"], id);

    let (same, _) = tracker_as(&fresh, BUDGET_MODULE, vec![Reply::Now(allow())]).await;
    assert_eq!(
        granted(&runner, Reassign, &params).await["budget_hold"]["owner"],
        BUDGET_MODULE
    );
    let asked = calls(&same);
    assert_eq!(asked.len(), 1);
    assert_eq!(asked[0]["method"], "budget.verdict");
    assert_eq!(asked[0]["params"]["request_id"], id);
    assert_eq!(calls(&other).len(), 1);
}

#[tokio::test]
async fn cancellation_checks_the_live_card_issuer_at_dispatch_not_the_selected_owner() {
    for withdrawal in [Some(false), Some(true), None] {
        let (subject, runner) = setup(true, true).await;
        let first = "fixture-cancel-original-card";
        let second = "fixture-cancel-other-card";
        let (_issuer, modules) =
            tracker_as(&subject, BUDGET_MODULE, vec![Reply::Now(card())]).await;
        refused(&runner, Reassign, &request(first)).await;

        let (fresh, runner) = reopen(&subject, true).await;
        let mut both = modules.clone();
        both[0]["module_id"] = json!(REPLACEMENT);
        let replacement = both.clone();
        both.as_array_mut().unwrap().push(modules[0].clone());
        // The first catalog entry owns new verdicts; both can receive their own cleanup.
        let replies = std::iter::once(Reply::Now(card()))
            .chain(withdrawal.map(|withdrawn| Reply::Now(json!({"withdrawn":withdrawn}))))
            .collect();
        let owner = Provider::script_tracking_bindings(&fresh.harness(), both, replies).await;
        refused(&runner, Reassign, &request(second)).await;
        if withdrawal.is_none() {
            let budget = tracked(&fresh);
            let consumer = owner.consumer.clone();
            budget.clone().before_withdrawal_send_for_test(move || {
                budget.observe_catalog(&replacement, Some(true), &consumer);
            });
        }

        let (ty, response) = runner
            .call("route.account_release", &json!({"admission_id":first}))
            .await;
        assert_eq!(ty, FrameType::Response, "{response}");
        assert_eq!(
            response["result"]["release"]["released"],
            withdrawal == Some(true),
            "{response}"
        );
        let sent = calls(&owner);
        let targets = owner.call_targets.lock().unwrap();
        assert_eq!(targets.first().unwrap(), REPLACEMENT);
        if withdrawal.is_some() {
            assert_eq!(
                sent.len(),
                2,
                "the live issuer did not receive its own withdrawal: {sent:?}"
            );
            assert_eq!(targets[1], BUDGET_MODULE);
            assert_eq!(
                sent[1],
                json!({"method":"budget.withdraw","params":{"request_id":first}})
            );
        } else {
            assert_eq!(
                sent.len(),
                1,
                "a disappeared issuer received a withdrawal: {sent:?}"
            );
        }
        let records = fresh
            .harness()
            .store()
            .account_read(|tx| tx.load_spending_records())
            .unwrap();
        let unresolved = |id| {
            records
                .approvals()
                .values()
                .any(|row| row.key.admission_id == id && !row.resolved)
        };
        assert_eq!(unresolved(first), withdrawal != Some(true));
        assert!(
            unresolved(second),
            "a confirmed withdrawal resolved another issuer's card"
        );
    }
}
