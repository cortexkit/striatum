use super::*;

mod late_middle_key_tests;

const A: &str = "fixture-paid-first";
const B: &str = "fixture-paid-sibling";
const C: &str = "fixture-paid-other";
const MISSING: &str = "fixture-missing";
const BLOCKED: &str = "fixture-blocked";
const EMPTY: &str = "fixture-empty";
const SHARED: &str = "fixture-shared-account";
const NOW: u64 = 1_800_000_000_000;

pub(super) fn catalog(ids: &[&str]) -> Catalog {
    let mut catalog = fixture::continue_catalog();
    catalog
        .models
        .iter_mut()
        .find(|model| model.route_key() == fixture::HOLD_FIRST)
        .unwrap()
        .priced_per_token = true;
    let template = catalog
        .accounts
        .iter()
        .find(|row| row.account_id == "account-1")
        .unwrap()
        .clone();
    catalog.accounts = ids
        .iter()
        .map(|&id| {
            let mut row = template.clone();
            row.credential_id = id.into();
            row.account_id = if matches!(id, A | B) { SHARED } else { id }.into();
            row.method = "apikey".into();
            row
        })
        .collect();
    catalog
}

pub(super) fn credit(key: &str, at: u64, expiry: u64, cents: i64) {
    // Give each key its own Console organization so a reading cannot fund
    // another key, including either of the two logins on the same account.
    let org = format!("console-{key}");
    let mut quota = crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap();
    quota.credential_orgs.insert(key.into(), org.clone());
    let reading = json!({
        "result":[{"provider":"fixture-console", "account":org, "source":"vault",
            "fetchedAt":account_selection::rfc3339(at as i64),
            "spend":[{"id":"fixture-credit", "label":"Console credit", "funding":"purchased", "basis":"reported",
                "expiresAt":account_selection::rfc3339(expiry as i64),
                "remaining":{"minor":cents,"exponent":2,"unit":"USD"}}]}],
        "completeProviders":[],
    });
    account_quota::apply_provider_reply(
        &mut quota,
        "fixture-console",
        &serde_json::to_vec(&reading).unwrap(),
        at as i64,
    )
    .unwrap();
    assert_eq!(
        account_quota::console_credit::live_total_micros(&quota, key, at as i64),
        Some(cents * 10_000)
    );
}

async fn start(subject: &KitSubject, runner: &Route, selected: bool) -> Value {
    start_on_surface(subject, runner, selected, false).await
}

async fn start_on_surface(
    subject: &KitSubject,
    runner: &Route,
    selected: bool,
    caller_bearing: bool,
) -> Value {
    subject.configure_catalog(&catalog(&[A])).await.unwrap();
    let mut admission = on_account_surface(request(RUN), caller_bearing);
    if selected {
        let owner = subject
            .harness()
            .bind(reserved(fixture::CONSUMER), None)
            .await;
        admission["decision_id"] = answer(owner.call("route.select", &json!({
            "consumer":fixture::SUMMARY,"pin":fixture::HOLD_FIRST,"requirements":{"iq":50},
            "task_ref":"fixture-paid-chain",
        })).await)["decision_id"].clone();
        assert!(admission["decision_id"].is_string());
    }
    let served = answer(runner.call("route.account_for", &admission).await);
    assert_eq!(served["account"]["credential_id"], A, "{served}");
    answer(runner.call("route.account_observe", &json!({
        "kind":"admission_started", "event_id":"fixture-original-start", "admission_id":RUN, "run_id":RUN,
    })).await);
    json!({"mode":"continue", "admission_id":RUN,"run_id":RUN,"conversation_key":RUN,
        "previous_decision_id":admission.get("decision_id").unwrap_or(&served["reason"]["decision_id"]),
        "selection_id":"fixture-replace-first",
        "exhausted":{"credential_id":A,"account":SHARED,"limit_window":BILLING_EXHAUSTED,"observed_at_ms":NOW}})
}

#[tokio::test]
async fn billing_replacement_offer_replays_after_reopen_without_another_extension() {
    let (subject, runner) = setup_billing(true, false, false).await;
    let harness = subject.harness();
    let owner = Provider::register(
        &harness,
        running_owner(),
        vec![Some(allow()), Some(allow())],
    )
    .await;
    let question = started_billing(&runner).await;
    let offer = answer(ask(&runner, &question).await);
    assert_eq!(offer["kind"], "offer", "{offer}");
    assert_ne!(
        offer["credential_id"],
        question["exhausted"]["credential_id"]
    );
    {
        let calls = owner.calls.lock().unwrap();
        assert_eq!(calls.len(), 2);
        let extension = &calls[1]["params"];
        assert_eq!(extension["credential_id"], offer["credential_id"]);
        assert_eq!(extension["hold_id"], HOLD);
        assert_eq!(
            extension["request_id"],
            continuation_extension(RUN, extension)
        );
    }

    let reopened = spend_kit_tests::reopen_checkpoint(&harness, "reopen-checked-paid-offer");
    let (subject, runner) = setup_with_harness(reopened, true, false).await;
    let owner = Provider::register(&subject.harness(), running_owner(), vec![]).await;
    assert_eq!(answer(ask(&runner, &question).await), offer);
    let mut different = question.clone();
    different["exhausted"]["observed_at_ms"] =
        json!(question["exhausted"]["observed_at_ms"].as_u64().unwrap() - 1);
    invalid(ask(&runner, &different).await, "selection_id");
    assert_eq!(answer(ask(&runner, &question).await), offer);
    assert!(owner.calls.lock().unwrap().is_empty());
}

fn next(question: &Value, offer: &Value, selection: &str) -> Value {
    let mut next = question.clone();
    next["selection_id"] = json!(selection);
    next["previous_decision_id"] = offer["decision_id"].clone();
    next["exhausted"]["credential_id"] = offer["credential_id"].clone();
    next["exhausted"]["account"] = offer["account"].clone();
    next
}

fn used(harness: &Harness, offer: &Value) -> (Option<i64>, String) {
    let db = rusqlite::Connection::open(harness.store_path()).unwrap();
    db.query_row("SELECT c.used_at_ms,a.state FROM account_continue c
        JOIN account_admission a ON a.principal=c.principal AND a.admission_id=c.reservation_id WHERE c.decision_id=?1",
        [offer["decision_id"].as_str().unwrap()], |row| Ok((row.get(0)?, row.get(1)?))).unwrap()
}

async fn report(
    runner: &Route,
    event: &str,
    kind: &str,
    account: &Value,
    credential: Option<&Value>,
) -> Value {
    let mut body = json!({"kind":kind,"event_id":event,"admission_id":RUN,"run_id":RUN,"served_account_id":account});
    if let Some(credential) = credential {
        body["credential_id"] = credential.clone();
    }
    answer(runner.call("route.account_observe", &body).await)
}

#[tokio::test]
async fn billing_keeps_the_paid_sibling_when_ordinary_admissions_prefer_a_plan() {
    use cortexkit_claustrum_client::ChargeBasis;

    const OAUTH: &str = "fixture-plan-oauth";
    const PLAN_KEY: &str = "fixture-plan-apikey";

    let _clock = crate::InjectedClock::set(NOW);
    let (subject, runner) = setup_billing(true, false, true).await;
    let original = start(&subject, &runner, true).await;
    let mut roster = catalog(&[A, B, OAUTH, PLAN_KEY]);
    roster.accounts[2].method = "oauth".into();
    subject.configure_catalog(&roster).await.unwrap();
    let harness = subject.harness();
    harness.edit_config(|config| {
        // Let the listing distinguish a plan key from the two pay-per-use keys.
        config["providers"][fixture::SUBSCRIPTION_PROVIDER]
            .as_object_mut()
            .unwrap()
            .remove("subscription");
    });
    {
        let shared = harness.credentials();
        let mut credentials = shared.lock().unwrap();
        let mut rows = credentials.listed_credentials().to_vec();
        rows.iter_mut()
            .find(|row| row.id == PLAN_KEY)
            .unwrap()
            .charge_basis = ChargeBasis::SubscriptionIncluded;
        credentials.apply_listing(
            &ScopedCredentialListing {
                credentials: rows,
                view: "fixture-mixed-payment-classes".into(),
                ..Default::default()
            },
            NOW,
        );
    }

    async fn ordinary_prefers_a_plan(runner: &Route, admission: &str) {
        let admitted = answer(runner.call("route.account_for", &request(admission)).await);
        assert!(
            matches!(
                admitted["account"]["credential_id"].as_str(),
                Some(OAUTH | PLAN_KEY)
            ),
            "{admitted}"
        );
    }

    ordinary_prefers_a_plan(&runner, "fixture-before-billing").await;
    let replacement = answer(ask(&runner, &original).await);
    assert_eq!(replacement["kind"], "offer", "{replacement}");
    assert_eq!(replacement["credential_id"], B);
    assert_eq!(replacement["account"], SHARED);
    ordinary_prefers_a_plan(&runner, "fixture-after-billing").await;

    report(
        &runner,
        "fixture-paid-sibling-started",
        "admission_started",
        &replacement["account"],
        Some(&replacement["credential_id"]),
    )
    .await;
    let exhausted = next(&original, &replacement, "fixture-paid-sibling-empty");
    assert_eq!(
        answer(ask(&runner, &exhausted).await),
        json!({"kind":"hold","routing_code":"account_pool_exhausted","detail":"no compatible account is available"})
    );
}

#[tokio::test]
async fn covered_plan_key_cannot_be_reoffered_by_late_billing_continuation() {
    use cortexkit_role_routing::capabilities::{ACCOUNT_OBSERVE_SUCCESS, COST_NOTHING_EXTRA};

    let _clock = crate::InjectedClock::set(NOW);
    describe::with_candidate_capabilities(
        &[
            COST_NOTHING_EXTRA,
            ACCOUNT_CONTINUE_BILLING,
            ACCOUNT_OBSERVE_SUCCESS,
        ],
        async {
            let (subject, runner) = setup_billing(true, true, true).await;
            subject.configure_catalog(&catalog(&[A])).await.unwrap();
            let harness = subject.harness();
            {
                let shared = harness.credentials();
                let mut credentials = shared.lock().unwrap();
                let mut rows = credentials.listed_credentials().to_vec();
                rows.iter_mut()
                    .find(|row| row.id == A)
                    .unwrap()
                    .charge_basis = cortexkit_claustrum_client::ChargeBasis::SubscriptionIncluded;
                credentials.apply_listing(
                    &ScopedCredentialListing {
                        view: "fixture-covered-billing-key".into(),
                        credentials: rows,
                        grant_tuples: crate::broca_credentials::every_permission(),
                        ..Default::default()
                    },
                    NOW,
                );
            }
            subject
                .configure_usage_reading(SHARED, "five_hour", 10, NOW)
                .await
                .unwrap();
            let mut admission = request(RUN);
            admission["cost"] = json!("nothing_extra");
            let (original, mut question) = start_continuation_from(&runner, RUN, &admission).await;
            assert_eq!(original["account"]["credential_id"], A, "{original}");
            assert_eq!(original["cost"], "nothing_extra", "{original}");
            assert!(original.get("budget_hold").is_none());

            let refused = answer(
                runner
                    .call(
                        "route.account_observe",
                        &json!({
                            "kind":"credential_refused", "event_id":"fixture-covered-empty",
                            "admission_id":RUN,"run_id":RUN,"served_account_id":SHARED,
                            "credential_id":A,"provider_code":BILLING_EXHAUSTED,
                        }),
                    )
                    .await,
            );
            assert_eq!(refused["observation"]["bound"], true, "{refused}");
            assert!(block(&harness, &question).is_some(), "{refused}");

            // Let an admission without a cost restriction take the due probe.
            let reprobe = NOW + crate::credential_fences::FENCE_PROBE_RECHECK_MS as u64 + 1;
            let _later = crate::InjectedClock::set(reprobe);
            subject
                .configure_usage_reading(SHARED, "five_hour", 10, reprobe)
                .await
                .unwrap();
            let sibling = request("fixture-covered-sibling");
            let served = answer(runner.call("route.account_for", &sibling).await);
            assert_eq!(served["account"]["credential_id"], A, "{served}");
            answer(
                runner
                    .call(
                        "route.account_observe",
                        &json!({
                            "kind":"attempt","event_id":"fixture-covered-sibling-success",
                            "admission_id":"fixture-covered-sibling","served_account_id":SHARED,
                            "credential_id":A,"attempt_outcome":{"status":"served"},
                        }),
                    )
                    .await,
            );
            assert!(block(&harness, &question).is_none());
            question["exhausted"]["limit_window"] = json!(BILLING_EXHAUSTED);
            assert_not_pay_per_use(ask(&runner, &question).await);
            assert_no_evidence(&harness, &question);
        },
    )
    .await;
}

#[tokio::test]
async fn reassign_cannot_return_to_a_run_only_billing_exclusion() {
    let _clock = crate::InjectedClock::set(NOW);
    let (subject, runner) = setup_billing(true, false, true).await;
    let question = start(&subject, &runner, true).await;
    let _later = crate::InjectedClock::set(NOW + 1_000);
    subject.configure_catalog(&catalog(&[A, B])).await.unwrap();
    credit(A, NOW + 1_000, NOW + 86_400_000, 20);
    let moved = answer(ask(&runner, &question).await);
    assert_eq!(moved["kind"], "offer", "{moved}");
    assert_eq!(moved["credential_id"], B, "{moved}");
    let harness = subject.harness();
    assert_eq!(
        saved_question(&harness, &question).unwrap()["routing_billing"],
        json!({"credential_id":A,"block_written":false})
    );
    assert!(block(&harness, &question).is_none());
    let used = report(
        &runner,
        "fixture-use-billing-move",
        "admission_started",
        &moved["account"],
        Some(&moved["credential_id"]),
    )
    .await;
    assert_eq!(used["observation"]["bound"], true, "{used}");

    let mut original = request(RUN);
    original["decision_id"] = question["previous_decision_id"].clone();
    let pinned = answer(runner.call("route.account_for", &original).await);
    assert_eq!(pinned["account"]["credential_id"], B, "{pinned}");
    subject.configure_catalog(&catalog(&[A])).await.unwrap();
    let independent = answer(
        runner
            .call("route.account_for", &request("fixture-unrelated-run"))
            .await,
    );
    assert_eq!(independent["account"]["credential_id"], A, "{independent}");

    let mut reassign =
        account_change_tests::under_pin("fixture-reassign-billing", "reassign", &pinned);
    reassign["conversation_key"] = json!(RUN);
    let (ty, reply) = runner.call("route.account_for", &reassign).await;
    assert_eq!(ty, FrameType::Error, "{reply}");
    assert_ne!(reply["code"], "pin_conflict", "{reply}");
    assert_ne!(reply["code"], "invalid_request", "{reply}");
}

#[tokio::test]
async fn late_reassignment_approval_cannot_offer_a_key_refused_to_its_run() {
    pending_move_excludes_its_runs_key(false).await;
}

#[tokio::test]
async fn reassignment_approval_excludes_its_runs_key_even_with_another_live_run_on_the_pin() {
    pending_move_excludes_its_runs_key(true).await;
}

async fn pending_move_excludes_its_runs_key(other_run: bool) {
    let _clock = crate::InjectedClock::set(NOW);
    let (subject, runner) = setup_billing(true, false, false).await;
    let harness = subject.harness();
    subject.configure_catalog(&catalog(&[A, C])).await.unwrap();
    let pending = json!({"decision":"pending","limit":limit(),"card_id":"fixture-pending-move"});
    let mut replies = vec![Some(allow()), Some(pending)];
    if other_run {
        replies.push(Some(json!({"decision":"allow"})));
    }
    replies.push(Some(allow()));
    let owner = Provider::register(&harness, running_owner(), replies).await;
    let only = |account, login| {
        json!({
            "view_digest":"fixture-move-logins","accounts":[{"account_id":account,"credential_id":login}],
        })
    };
    let mut first_request = request(RUN);
    first_request["candidates"] = only(C, C);
    let first = answer(runner.call("route.account_for", &first_request).await);
    assert_eq!(first["account"]["credential_id"], C, "{first}");
    assert_eq!(first["budget_hold"]["hold_id"], HOLD, "{first}");
    answer(runner.call("route.account_observe", &json!({
        "kind":"admission_started","event_id":"fixture-move-source-start","admission_id":RUN,"run_id":RUN,
    })).await);

    let mut move_request =
        account_change_tests::under_pin("fixture-pending-reassign", "reassign", &first);
    move_request["conversation_key"] = json!(RUN);
    move_request["candidates"] = only(SHARED, A);
    let (ty, paused) = runner.call("route.account_for", &move_request).await;
    assert_eq!(ty, FrameType::Error, "{paused}");
    assert_eq!(
        paused["detail"]["card_id"], "fixture-pending-move",
        "{paused}"
    );
    assert_eq!(owner.calls.lock().unwrap()[1]["params"]["credential_id"], A);

    let _later = crate::InjectedClock::set(NOW + if other_run { 1_000 } else { 45 * 60_000 });
    if other_run {
        let next = "fixture-newer-run";
        let mut new_request = request(next);
        new_request["conversation_key"] = json!(RUN);
        new_request["candidates"] = only(C, C);
        let new = answer(runner.call("route.account_for", &new_request).await);
        assert_eq!(new["pin"]["id"], first["pin"]["id"], "{first} -> {new}");
        answer(runner.call("route.account_observe", &json!({
            "kind":"admission_started","event_id":"fixture-newer-run-start","admission_id":next,"run_id":next,
        })).await);
    }

    // A billing answer may arrive while the move is waiting for its card.
    // Keep the key usable for other runs, but exclude it for this card's run.
    let record = striatum_store::V1Recorded {
        body_json: json!({"run_id":RUN,"admission_id":RUN,"exhausted":{
            "account":SHARED,"credential_id":A,"limit_window":BILLING_EXHAUSTED,
        }})
        .to_string(),
        answer_json: json!({"kind":"hold"}).to_string(),
    };
    let marker = striatum_store::BillingContinuationMarker {
        credential_id: A.into(),
        block_written: false,
    };
    crate::account_writer::execute(
        harness.store(),
        striatum_store::AccountCommandKind::Repair,
        move |tx| {
            let row = tx.open_admission(&principal(), RUN)?.unwrap();
            assert_eq!(
                tx.live_run_on_pin(
                    &principal(),
                    &row.conversation_hash,
                    &row.provider,
                    &row.account_id
                )
                .as_deref(),
                other_run.then_some("fixture-newer-run"),
            );
            tx.record_continuation(
                &principal(),
                "fixture-late-billing-answer",
                striatum_store::ContinuationRecord::Billing {
                    record: &record,
                    marker: &marker,
                },
                RUN,
                RUN,
                first["reason"]["decision_id"].as_str().unwrap(),
                None,
            )
        },
    )
    .unwrap();
    assert_eq!(exclusions(&harness), [A.to_owned()].into());

    let (ty, reply) = runner.call("route.account_for", &move_request).await;
    assert_eq!(ty, FrameType::Error, "{reply}");
    assert_ne!(
        reply["detail"]["card_id"], "fixture-pending-move",
        "{reply}"
    );
    assert!(harness
        .store()
        .v1_admission(&principal(), "fixture-pending-reassign")
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn billing_replacement_follows_credit_order_and_preserves_a_used_chain() {
    for caller_bearing in [false, true] {
        check_billing_replacement(caller_bearing).await;
    }
}

async fn check_billing_replacement(caller_bearing: bool) {
    let _clock = crate::InjectedClock::set(NOW);
    let ids = [A, B, C, MISSING, BLOCKED, EMPTY];
    for selected in [false, true] {
        let (subject, runner) = setup_billing(true, false, true).await;
        let original = start_on_surface(&subject, &runner, selected, caller_bearing).await;
        subject.configure_catalog(&catalog(&ids)).await.unwrap();
        let harness = subject.harness();
        // The conformance fixture loads vault and quota views independently.
        // A paid reading is usable only when both name the same listing.
        let view = harness
            .credentials()
            .lock()
            .unwrap()
            .listing_version()
            .unwrap()
            .0
            .to_owned();
        crate::ACCOUNT_QUOTA
            .get()
            .unwrap()
            .lock()
            .unwrap()
            .roster
            .as_mut()
            .unwrap()
            .view = view;
        for (i, key) in [A, B, C, EMPTY].into_iter().enumerate() {
            credit(
                key,
                NOW,
                NOW + (i as u64 + 1) * 60_000,
                if key == EMPTY { 0 } else { 100 },
            );
        }
        crate::account_writer::record_credential_entitlement_fence(
            harness.store(),
            &striatum_core::route_state_store::CredentialRefusal {
                provider_id: fixture::SUBSCRIPTION_PROVIDER.into(),
                credential_id: BLOCKED.into(),
                code: "credential_refused".into(),
            },
            None,
            NOW as i64,
        )
        .unwrap();

        // A separate reservation for this conversation has moved its affinity
        // since the run started. That missing balance must not win the switch.
        let mut stale = on_account_surface(request("fixture-stale-affinity"), caller_bearing);
        stale["conversation_key"] = json!(RUN);
        stale["candidates"] = json!({"view_digest":"fixture-roster","accounts":[{
            "account_id":MISSING,"credential_id":MISSING
        }]});
        let stale = answer(runner.call("route.account_for", &stale).await);
        assert_eq!(stale["account"]["credential_id"], MISSING, "{stale}");

        let first = answer(ask(&runner, &original).await);
        assert_eq!(first["kind"], "offer", "{first}");
        assert_eq!(first["credential_id"], B);
        assert_eq!(first["account"], SHARED);
        assert_eq!(used(&harness, &first), (None, "reserved".into()));
        report(
            &runner,
            "fixture-wrong-login",
            "admission_started",
            &first["account"],
            Some(&json!(A)),
        )
        .await;
        assert_eq!(used(&harness, &first), (None, "reserved".into()));

        let (kind, credential) = if selected {
            ("attempt", None)
        } else {
            ("admission_started", Some(&first["credential_id"]))
        };
        report(
            &runner,
            "fixture-first-use",
            kind,
            &first["account"],
            credential,
        )
        .await;
        let recorded = used(&harness, &first);
        assert!(recorded.0.is_some());
        assert_eq!(recorded.1, "started");
        let duplicate = report(
            &runner,
            "fixture-first-use",
            kind,
            &first["account"],
            credential,
        )
        .await;
        assert_eq!(duplicate["observation"]["duplicate"], true, "{duplicate}");
        report(
            &runner,
            "fixture-late-login",
            "attempt",
            &first["account"],
            Some(&json!(A)),
        )
        .await;
        assert_eq!(used(&harness, &first), recorded);

        let _after = crate::InjectedClock::set(NOW + 1_000);
        credit(A, NOW + 1_000, NOW + 60_000, 500);
        assert!(!crate::account_writer::clear_blocks_for_login(
            harness.store(),
            A,
            &[],
            NOW as i64 + 1_000
        )
        .unwrap()
        .is_empty());
        let next_question = next(&original, &first, "fixture-replace-second");
        let second = answer(ask(&runner, &next_question).await);
        assert_eq!(second["kind"], "offer", "{second}");
        assert_eq!(second["credential_id"], C);
        report(
            &runner,
            "fixture-second-use",
            "admission_started",
            &second["account"],
            Some(&second["credential_id"]),
        )
        .await;
        assert_eq!(used(&harness, &second).1, "started");

        let third_question = next(&next_question, &second, "fixture-replace-third");
        let third = answer(ask(&runner, &third_question).await);
        assert_eq!(third["kind"], "offer", "{third}");
        assert_eq!(third["credential_id"], MISSING);
        report(
            &runner,
            "fixture-third-use",
            "attempt",
            &third["account"],
            None,
        )
        .await;
        assert_eq!(used(&harness, &third).1, "started");
        let exhausted = answer(
            ask(
                &runner,
                &next(&third_question, &third, "fixture-replace-empty"),
            )
            .await,
        );
        assert_eq!(
            exhausted,
            json!({"kind":"hold","routing_code":"account_pool_exhausted","detail":"no compatible account is available"})
        );

        let reopened = spend_kit_tests::reopen_checkpoint(&harness, "reopen-paid-chain");
        let (reopened, restarted) = setup_with_harness(reopened, true, true).await;
        assert_eq!(answer(ask(&restarted, &original).await), first);
        let mut changed = original;
        changed["exhausted"]["observed_at_ms"] = json!(NOW - 1);
        invalid(ask(&restarted, &changed).await, "selection_id");
        changed["exhausted"]["observed_at_ms"] = json!(NOW);
        assert_eq!(answer(ask(&restarted, &changed).await), first);

        report(
            &restarted,
            "fixture-chain-finished",
            "run_finished",
            &third["account"],
            None,
        )
        .await;
        for offer in [first, second, third] {
            assert_eq!(used(&reopened.harness(), &offer).1, "finished");
        }
    }
}
