use super::*;
use crate::routing_clock::InjectedClock;
use crate::routing_v1::budget::{self, Budget};
use striatum_store::{AccountAdmissionRow, AccountAffinityRow};

const ALTERNATE_HOLD: &str = "fixture-alternate-hold";
const THIRD: &str = "fixture-third";
const THIRD_CREDENTIAL: &str = "credential-3";
const THIRD_HOLD: &str = "fixture-third-hold";
const RUN: &str = "fixture-linked-run";

fn principal() -> String {
    format!("reserved:{}", fixture::RUNNER_ONE)
}

fn admission(harness: &Harness, id: &str) -> AccountAdmissionRow {
    harness
        .store()
        .account_read(|tx| tx.admission(&principal(), id))
        .unwrap()
        .unwrap()
}

fn affinity(harness: &Harness, row: &AccountAdmissionRow) -> AccountAffinityRow {
    harness
        .store()
        .account_read(|tx| tx.affinity(&row.principal, &row.conversation_hash, &row.provider))
        .unwrap()
        .unwrap()
}

fn assert_persisted_pin(harness: &Harness, row: &AccountAdmissionRow) {
    let pin = harness.store().with_reader_for_test(|conn| {
        conn.query_row(
            "SELECT pin_generation, account_id, credential_id FROM account_pin WHERE pin_id = ?1",
            [&row.pin_id],
            |columns| Ok((columns.get::<_, i64>(0)?, columns.get::<_, String>(1)?, columns.get::<_, String>(2)?)),
        )
    }).unwrap();
    assert_eq!(
        pin,
        (
            i64::try_from(row.pin_generation).unwrap(),
            row.account_id.clone(),
            row.credential_id.clone()
        )
    );
}

fn binding(harness: &Harness, source: &Value) -> (String, Option<String>) {
    let identity = harness
        .store()
        .decision_provider_identity(source["decision_id"].as_str().unwrap())
        .unwrap()
        .unwrap();
    (identity.account_ref, identity.credential_id)
}

fn assert_current(harness: &Harness, row: &AccountAdmissionRow) {
    assert_eq!(
        current(harness),
        (
            row.pin_id.clone(),
            row.credential_id.clone(),
            Some(row.account_id.clone())
        )
    );
    let stored = harness
        .store()
        .account_read(|tx| {
            tx.parent_used_account(
                &row.principal,
                &row.conversation_hash,
                &row.provider,
                crate::now_ms() as i64,
            )
        })
        .unwrap();
    assert_eq!(stored.as_deref(), Some(row.account_id.as_str()));
    assert_latest(harness, &row.admission_id);
}

fn demand(harness: &Harness, row: &AccountAdmissionRow) -> Vec<u64> {
    harness
        .store()
        .account_read(|tx| tx.demand(&row.provider, &row.account_id, None))
        .unwrap()
        .into_iter()
        .map(|charge| charge.request_bytes)
        .collect()
}

fn holds(harness: &Harness, row: &AccountAdmissionRow) -> bool {
    let hold = budget::stored_hold(&row.reply_json).unwrap().unwrap();
    Budget::for_connection(&harness.credentials())
        .unwrap()
        .knows_hold_for_test(&hold)
}

fn assert_hold(row: &AccountAdmissionRow, id: &str) {
    let hold = budget::stored_hold(&row.reply_json).unwrap().unwrap();
    assert_eq!(hold.hold_id, id);
    assert_eq!(hold.owner(), BUDGET_MODULE);
}

async fn observe(runner: &Route, id: &str, kind: &str, event: &str) -> Value {
    answer(
        runner
            .call(
                "route.account_observe",
                &json!({
                    "kind":kind, "event_id":event, "admission_id":id, "run_id":RUN,
                }),
            )
            .await,
    )["observation"]
        .clone()
}

async fn release(runner: &Route, id: &str) -> Value {
    answer(
        runner
            .call("route.account_release", &json!({"admission_id":id}))
            .await,
    )["release"]
        .clone()
}

async fn granted() -> (Arc<Harness>, Route, Provider, Value, Value) {
    granted_with_third(false).await
}

async fn granted_with_third(extra: bool) -> (Arc<Harness>, Route, Provider, Value, Value) {
    granted_with_reply(
        extra,
        json!({
            "decision":"allow", "hold_id":THIRD_HOLD, "hold_expires_at_ms":EXPIRES,
        }),
    )
    .await
}

async fn granted_with_reply(
    extra: bool,
    third: Value,
) -> (Arc<Harness>, Route, Provider, Value, Value) {
    let (subject, runner) = computer_pair().await;
    if extra {
        set_key_roster(&subject, true).await;
    }
    let harness = subject.harness();
    let source = source_request(&subject).await;
    let owner = Provider::register(
        &harness,
        strict_owner(),
        vec![Some(allow()), Some(alternate_allow()), Some(third)],
    )
    .await;
    let kept = answer(runner.call("route.account_for", &source).await);
    assert_eq!(kept["account"]["credential_id"], A);
    start(&runner, SOURCE).await;
    let a = admission(&harness, SOURCE);
    let before = affinity(&harness, &a);
    let params = linked(&source, ALTERNATE, json!([A]));
    let reply = answer(runner.call("route.account_for", &params).await);
    assert_eq!(reply["account"]["credential_id"], B);
    assert_eq!(
        reply,
        answer(runner.call("route.account_for", &params).await)
    );
    assert_eq!(admission(&harness, SOURCE).state, "started");
    assert_eq!(affinity(&harness, &a), before);
    assert_current(&harness, &a);
    assert_eq!(
        binding(&harness, &source),
        (a.account_id.clone(), Some(A.into()))
    );
    let b = admission(&harness, ALTERNATE);
    assert_eq!(b.state, "reserved");
    assert!(b.started_at.is_none());
    assert_eq!(reply["pin"]["id"], b.pin_id);
    assert_eq!(reply["pin"]["generation"], b.pin_generation);
    assert_ne!(b.pin_id, a.pin_id);
    assert_eq!(b.pin_generation, a.pin_generation + 1);
    assert_persisted_pin(&harness, &a);
    assert_persisted_pin(&harness, &b);
    let stored: Value = serde_json::from_str(&b.reply_json).unwrap();
    assert_eq!(
        stored["_provisional_runner_pin"]["baseline"],
        json!({
            "id":a.pin_id, "generation":a.pin_generation, "credential_id":A,
        })
    );
    assert!(a.charged && b.charged);
    assert_eq!(demand(&harness, &a), [a.request_bytes]);
    assert_eq!(demand(&harness, &b), [b.request_bytes]);
    assert_hold(&a, HOLD);
    assert_hold(&b, ALTERNATE_HOLD);
    assert!(holds(&harness, &a) && holds(&harness, &b));
    assert_eq!(owner.calls.lock().unwrap().len(), 2);
    (harness, runner, owner, source, reply)
}

fn assert_promoted(harness: &Harness, source: &Value, late: bool) -> AccountAdmissionRow {
    let b = admission(harness, ALTERNATE);
    assert_eq!(b.state, "started");
    assert_eq!(b.run_id.as_deref(), Some(RUN));
    assert_eq!(b.started_late, late);
    assert!(b.charged);
    assert_eq!(demand(harness, &b), [b.request_bytes]);
    let promoted = affinity(harness, &b);
    assert_eq!(promoted.pin_id, b.pin_id);
    assert_eq!(promoted.pin_generation, b.pin_generation);
    assert_eq!(promoted.lease_valid_until, Some(b.lease_valid_until));
    assert_persisted_pin(harness, &b);
    assert_eq!(
        binding(harness, source),
        (b.account_id.clone(), Some(B.into()))
    );
    assert_current(harness, &b);
    assert_hold(&b, ALTERNATE_HOLD);
    b
}

#[tokio::test]
async fn provisional_start_promotes_while_source_runs_and_its_later_finish_leaves_the_new_pin() {
    let (harness, runner, owner, source, _) = granted().await;
    let a = admission(&harness, SOURCE);
    start(&runner, ALTERNATE).await;
    let b = assert_promoted(&harness, &source, false);
    assert_eq!(admission(&harness, SOURCE), a);
    assert!(holds(&harness, &a) && holds(&harness, &b));

    let promoted = affinity(&harness, &b);
    let finished = observe(&runner, SOURCE, "run_finished", "fixture-source-finish").await;
    assert_eq!(finished["bound"], true);
    assert_eq!(admission(&harness, SOURCE).state, "finished");
    assert_eq!(assert_promoted(&harness, &source, false), b);
    assert_eq!(affinity(&harness, &b), promoted);
    assert_eq!(demand(&harness, &a), [a.request_bytes]);
    assert!(holds(&harness, &b));
    assert_eq!(owner.calls.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn displaced_run_renews_while_a_provisional_alternate_waits_to_start() {
    use cortexkit_claustrum_client::{ChargeBasis, ScopedCredentialListing};
    use cortexkit_role_routing::capabilities::COST_NOTHING_EXTRA;

    crate::routing_v1::describe::with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
        let (subject, runner) = computer_pair().await;
        set_key_roster(&subject, true).await;
        let harness = subject.harness();
        let now = crate::now_ms();
        let _clock = InjectedClock::set(now);
        {
            let shared = harness.credentials();
            let mut view = shared.lock().unwrap();
            let mut credentials = view.listed_credentials().to_vec();
            credentials
                .iter_mut()
                .find(|row| row.id == THIRD_CREDENTIAL)
                .unwrap()
                .charge_basis = ChargeBasis::SubscriptionIncluded;
            view.apply_listing(
                &ScopedCredentialListing {
                    view: "fixture-covered-third-key".into(),
                    credentials,
                    grant_tuples: crate::broca_credentials::every_permission(),
                    ..Default::default()
                },
                now,
            );
        }
        let owner = Provider::register(
            &harness,
            strict_owner(),
            vec![Some(allow()), Some(alternate_allow())],
        )
        .await;
        let reading =
            |used, at| subject.configure_usage_reading("account-3", "five_hour", used, at);
        reading(10, now).await.unwrap();
        let mut covered = request(SOURCE);
        covered["admission_id"] = json!(THIRD);
        covered["cost"] = json!("nothing_extra");
        let old = answer(runner.call("route.account_for", &covered).await);
        assert_eq!(old["account"]["credential_id"], THIRD_CREDENTIAL);
        assert!(old.get("budget_hold").is_none());
        answer(
            runner
                .call(
                    "route.account_observe",
                    &json!({
                        "kind":"admission_started", "event_id":"fixture-covered-start",
                        "admission_id":THIRD, "run_id":THIRD,
                    }),
                )
                .await,
        );

        let _clock = InjectedClock::set(now + 1_000);
        reading(100, crate::now_ms()).await.unwrap();
        let source = source_request(&subject).await;
        let baseline = answer(runner.call("route.account_for", &source).await);
        assert_eq!(baseline["account"]["credential_id"], A);
        start(&runner, SOURCE).await;
        let alternate = answer(
            runner
                .call("route.account_for", &linked(&source, ALTERNATE, json!([A])))
                .await,
        );
        assert_eq!(alternate["account"]["credential_id"], B);

        let mut early = request(SOURCE);
        early["admission_id"] = json!("fixture-early-renewal");
        early["mode"] = json!("renew");
        early["expected_pin"] =
            json!({"id": alternate["pin"]["id"], "generation": alternate["pin"]["generation"]});
        let (ty, refused) = runner.call("route.account_for", &early).await;
        assert_eq!(ty, FrameType::Error, "{refused}");
        assert_eq!(refused["code"], "pin_generation_conflict");

        let _clock = InjectedClock::set(now + 2_000);
        reading(10, crate::now_ms()).await.unwrap();
        let mut renew = request(SOURCE);
        renew["admission_id"] = json!("fixture-displaced-renewal");
        renew["mode"] = json!("renew");
        renew["expected_pin"] =
            json!({"id": old["pin"]["id"], "generation": old["pin"]["generation"]});
        let renewed = answer(runner.call("route.account_for", &renew).await);
        assert_eq!(renewed["account"], old["account"]);
        assert_eq!(renewed["pin"]["id"], old["pin"]["id"]);
        assert_eq!(current(&harness).0, baseline["pin"]["id"]);
        start(&runner, ALTERNATE).await;
        assert_promoted(&harness, &source, false);
        assert_eq!(owner.calls.lock().unwrap().len(), 2);
    })
    .await;
}

#[tokio::test]
async fn provisional_start_after_source_finishes_and_after_reload_promotes_the_baseline() {
    let (harness, runner, owner, source, grant) = granted().await;
    let a = admission(&harness, SOURCE);
    let b = admission(&harness, ALTERNATE);
    observe(&runner, SOURCE, "run_finished", "fixture-source-finish").await;
    assert_eq!(admission(&harness, SOURCE).state, "finished");
    let baseline = affinity(&harness, &a);
    assert_eq!(baseline.pin_id, a.pin_id);
    let (fresh, runner) = reopen(&harness).await;
    let fresh = fresh.harness();
    let fresh_owner = Provider::register(&fresh, strict_owner(), vec![]).await;
    assert_eq!(affinity(&fresh, &a), baseline);
    assert_eq!(
        binding(&fresh, &source),
        (a.account_id.clone(), Some(A.into()))
    );
    assert_latest(&fresh, SOURCE);
    assert_eq!(admission(&fresh, ALTERNATE), b);
    assert_eq!(
        answer(
            runner
                .call("route.account_for", &linked(&source, ALTERNATE, json!([A])))
                .await
        ),
        grant
    );
    start(&runner, ALTERNATE).await;
    assert_promoted(&fresh, &source, false);
    assert_eq!(admission(&fresh, SOURCE).state, "finished");
    assert_eq!(owner.calls.lock().unwrap().len(), 2);
    assert!(fresh_owner.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn provisional_start_after_deadline_wins_if_the_writer_has_not_lapsed_it() {
    let (harness, runner, owner, source, _) = granted().await;
    let b = admission(&harness, ALTERNATE);
    let late = b.admission_valid_until + 1;
    let _clock = InjectedClock::set(late as u64);
    start(&runner, ALTERNATE).await;
    let started = assert_promoted(&harness, &source, true);
    assert_eq!(started.started_at, Some(late));
    assert!(
        crate::account_writer::tick_with_lapsed_grants(harness.store(), late)
            .unwrap()
            .is_empty()
    );
    assert_eq!(assert_promoted(&harness, &source, true), started);
    assert_eq!(owner.calls.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn provisional_observed_attempt_prevents_lapse_without_promoting_until_start() {
    let (harness, runner, owner, source, _) = granted().await;
    let a = admission(&harness, SOURCE);
    let b = admission(&harness, ALTERNATE);
    let attempt = observe(&runner, ALTERNATE, "attempt", "fixture-attempt").await;
    assert_eq!(attempt["bound"], true);
    let observed = admission(&harness, ALTERNATE);
    assert!(observed.last_observed_at.is_some());
    assert!(observed.started_at.is_none());
    let late = b.admission_valid_until + 1;
    let _clock = InjectedClock::set(late as u64);
    assert!(
        crate::account_writer::tick_with_lapsed_grants(harness.store(), late)
            .unwrap()
            .is_empty()
    );
    assert_current(&harness, &a);
    assert_eq!(admission(&harness, ALTERNATE), observed);
    assert_eq!(demand(&harness, &b), [b.request_bytes]);
    assert!(holds(&harness, &b));
    start(&runner, ALTERNATE).await;
    assert_promoted(&harness, &source, true);
    assert_eq!(owner.calls.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn duplicate_provisional_start_and_release_after_start_do_not_move_or_return_anything() {
    let (harness, runner, owner, source, _) = granted().await;
    start(&runner, ALTERNATE).await;
    let b = assert_promoted(&harness, &source, false);
    let promoted = affinity(&harness, &b);
    observe(
        &runner,
        ALTERNATE,
        "admission_started",
        "fixture-duplicate-start",
    )
    .await;
    let released = release(&runner, ALTERNATE).await;
    assert_eq!(released["state"], "started");
    assert_eq!(released["released"], false);
    assert_eq!(released["lease_ended"], false);
    assert_eq!(assert_promoted(&harness, &source, false), b);
    assert_eq!(affinity(&harness, &b), promoted);
    assert!(holds(&harness, &b));
    assert_eq!(owner.calls.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn starting_a_provisional_admission_preserves_a_new_pin_after_key_failure() {
    let (harness, runner, owner, source, _) = granted_with_reply(true, allow()).await;
    let first = admission(&harness, SOURCE);
    let observed = answer(
        runner
            .call(
                "route.account_observe",
                &json!({
                    "kind":"credential_refused", "event_id":"fixture-source-key-refused",
                    "admission_id":SOURCE, "provider_code":"billing_exhausted", "credential_id":A,
                }),
            )
            .await,
    );
    assert_eq!(observed["observation"]["bound"], true);

    let mut reassign = source;
    reassign["admission_id"] = json!(THIRD);
    reassign["mode"] = json!("reassign");
    reassign["expected_pin"] = json!({"id": first.pin_id, "generation": first.pin_generation});
    reassign["candidates"] = json!({"view_digest":"fixture-third-key", "accounts":[
        {"account_id":"account-3", "credential_id":THIRD_CREDENTIAL},
    ]});
    let third = answer(runner.call("route.account_for", &reassign).await);
    assert_eq!(third["account"]["credential_id"], THIRD_CREDENTIAL);
    let winner = affinity(&harness, &first);
    assert_ne!(winner.pin_id, first.pin_id);
    assert_eq!(third["pin"]["id"], winner.pin_id);

    start(&runner, ALTERNATE).await;
    let alternate = admission(&harness, ALTERNATE);
    assert!(alternate.started_at.is_some());
    assert_eq!(alternate.credential_id, B);
    assert_eq!(affinity(&harness, &alternate), winner);
    assert_eq!(owner.calls.lock().unwrap().len(), 3);
}

#[tokio::test]
async fn later_provisional_pin_wins_and_the_older_grant_starts_without_promoting() {
    let (harness, runner, owner, source, _) = granted_with_third(true).await;
    let a = admission(&harness, SOURCE);
    let b = admission(&harness, ALTERNATE);
    answer(
        runner
            .call("route.account_for", &linked(&source, THIRD, json!([A, B])))
            .await,
    );
    let c = admission(&harness, THIRD);
    assert_eq!(c.pin_generation, b.pin_generation + 1);
    assert_current(&harness, &a);
    start(&runner, THIRD).await;
    let c = admission(&harness, THIRD);
    let winner = affinity(&harness, &c);
    start(&runner, ALTERNATE).await;
    let b = admission(&harness, ALTERNATE);
    assert!(b.started_at.is_some());
    assert!(b.charged && c.charged);
    assert_eq!(demand(&harness, &b), [b.request_bytes]);
    assert_eq!(demand(&harness, &c), [c.request_bytes]);
    assert_eq!(affinity(&harness, &b), winner);
    assert_eq!(winner.lease_valid_until, Some(c.lease_valid_until));
    assert_eq!(
        binding(&harness, &source),
        (c.account_id.clone(), Some(THIRD_CREDENTIAL.into()))
    );
    assert_current(&harness, &c);
    assert_eq!(admission(&harness, SOURCE), a);
    assert_hold(&b, ALTERNATE_HOLD);
    assert_hold(&c, THIRD_HOLD);
    assert!(holds(&harness, &b) && holds(&harness, &c));
    assert_eq!(owner.calls.lock().unwrap().len(), 3);
}

fn assert_released(harness: &Harness) -> AccountAdmissionRow {
    let b = admission(harness, ALTERNATE);
    assert_eq!(b.state, "released");
    assert!(b.started_at.is_none());
    assert!(b.run_id.is_none());
    assert!(b.last_observed_at.is_none());
    assert_eq!(
        Some(b.lease_valid_until),
        b.released_at.map(|at| at.min(b.admission_valid_until))
    );
    assert!(demand(harness, &b).is_empty());
    b
}

#[tokio::test]
async fn provisional_unused_release_leaves_source_and_allows_a_fresh_linked_request() {
    let (harness, runner, owner, source, _) = granted_with_third(true).await;
    let a = admission(&harness, SOURCE);
    let baseline = affinity(&harness, &a);
    let released = release(&runner, ALTERNATE).await;
    assert_eq!(released["released"], true);
    assert_eq!(released["lease_ended"], true);
    let b = assert_released(&harness);
    assert!(!holds(&harness, &b));
    start(&runner, ALTERNATE).await;
    assert_eq!(release(&runner, ALTERNATE).await["released"], false);
    assert_eq!(assert_released(&harness), b);
    assert_eq!(admission(&harness, SOURCE), a);
    assert_eq!(affinity(&harness, &a), baseline);
    assert_current(&harness, &a);
    assert_eq!(
        binding(&harness, &source),
        (a.account_id.clone(), Some(A.into()))
    );
    let response = answer(
        runner
            .call("route.account_for", &linked(&source, THIRD, json!([A, B])))
            .await,
    );
    assert_eq!(response["account"]["credential_id"], THIRD_CREDENTIAL);
    let calls = owner.calls.lock().unwrap();
    assert_eq!(calls.len(), 3, "{calls:?}");
    verify_question(&calls[2]["params"], THIRD, THIRD_CREDENTIAL);
}

#[tokio::test]
async fn provisional_lapse_commits_before_tracker_return_and_late_start_cannot_reopen() {
    let (harness, _runner, owner, source, _) = granted().await;
    let a = admission(&harness, SOURCE);
    let before = affinity(&harness, &a);
    let b = admission(&harness, ALTERNATE);
    let (fresh, resumed) = reopen(&harness).await;
    let fresh = fresh.harness();
    let witness = fresh.clone();
    let fresh_owner = Provider::script(
        &fresh,
        unused_release_owner(strict_owner()),
        vec![Reply::Apply(Box::new(move |call| {
            assert_eq!(
                call,
                &json!({"method":"budget.release", "params":{"hold_id":ALTERNATE_HOLD}})
            );
            assert_released(&witness);
            // The runner may have settled the hold before it crashed without
            // releasing the admission. A false reply must not reopen the grant.
            Reply::Now(json!({"released":false}))
        }))],
    )
    .await;
    let late = b.admission_valid_until + 1;
    let _clock = InjectedClock::set(late as u64);
    let lapsed = crate::account_writer::tick_with_lapsed_grants(fresh.store(), late).unwrap();
    assert_eq!(lapsed.len(), 1);
    let released = assert_released(&fresh);
    assert!(fresh_owner.calls.lock().unwrap().is_empty());
    let budget = Budget::for_connection(&fresh.credentials()).unwrap();
    for grant in lapsed {
        budget.return_lapsed(fresh.store(), grant).await;
    }
    start(&resumed, ALTERNATE).await;
    assert_eq!(release(&resumed, ALTERNATE).await["released"], false);
    assert!(
        crate::account_writer::tick_with_lapsed_grants(fresh.store(), late + 1)
            .unwrap()
            .is_empty()
    );
    assert_eq!(assert_released(&fresh), released);
    assert_eq!(admission(&fresh, SOURCE), a);
    assert_eq!(affinity(&fresh, &a), before);
    assert_current(&fresh, &a);
    assert_eq!(
        binding(&fresh, &source),
        (a.account_id.clone(), Some(A.into()))
    );
    assert_eq!(fresh_owner.calls.lock().unwrap().len(), 1);
    assert_eq!(owner.calls.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn runner_crash_after_hold_return_and_lapse_settle_only_the_alternate_hold() {
    use subc_client_rs::CallOptions;
    use subc_protocol::{BindIdentity, RouteTarget};

    const ALTERNATE_ISSUER: &str = "fixture-alternate-issuer";
    let (subject, runner) = computer_pair().await;
    let harness = subject.harness();
    let source = source_request(&subject).await;
    let original = Provider::register(&harness, strict_owner(), vec![Some(allow())]).await;
    answer(runner.call("route.account_for", &source).await);
    start(&runner, SOURCE).await;
    let a = admission(&harness, SOURCE);

    let mut listing = strict_owner();
    listing[0]["module_id"] = json!(ALTERNATE_ISSUER);
    // Keep Tracker's settlement state separate from either caller's receipt.
    let settled = Arc::new(Mutex::new(BTreeSet::new()));
    let settlements = settled.clone();
    let owner = Provider::script_tracking_bindings(
        &harness,
        listing.clone(),
        vec![
            Reply::Apply(Box::new(|call| {
                verify_question(&call["params"], ALTERNATE, B);
                Reply::Now(alternate_allow())
            })),
            Reply::Repeat(Arc::new(move |call, _| {
                assert_eq!(
                    call,
                    &json!({"method":"budget.release", "params":{"hold_id":ALTERNATE_HOLD}})
                );
                let first = settlements
                    .lock()
                    .unwrap()
                    .insert((ALTERNATE, B, ALTERNATE_ISSUER));
                Reply::Now(json!({"released":first}))
            })),
        ],
    )
    .await;
    let linked = linked(&source, ALTERNATE, json!([A]));
    let reads = harness
        .store()
        .trace_admission_group_reads_for_test()
        .unwrap();
    reads.take();
    let grant = answer(runner.call("route.account_for", &linked).await);
    let (ordinary, _) = reads.take();
    assert!(
        ordinary.is_empty(),
        "linked admission read SQL: {ordinary:?}"
    );
    assert_eq!(grant["account"]["credential_id"], B);
    let b = admission(&harness, ALTERNATE);
    let hold = budget::stored_hold(&b.reply_json).unwrap().unwrap();
    assert_eq!(
        (hold.owner(), hold.hold_id.as_str()),
        (ALTERNATE_ISSUER, ALTERNATE_HOLD)
    );
    assert_eq!(demand(&harness, &b), [b.request_bytes]);

    // The runner returns its hold directly to Tracker, then crashes before it
    // can release the admission. Routing still sees a charged reservation.
    let options = CallOptions::default()
        .with_consumer_capability("open-spend-limit/v1")
        .unwrap();
    let tracker = owner
        .consumer
        .open_route(
            RouteTarget::ManagementSurface {
                module_id: ALTERNATE_ISSUER.into(),
            },
            BindIdentity::new(DEFAULT_MODULE_ID, "spending-limit"),
            options.clone(),
        )
        .await
        .unwrap();
    let wire = serde_json::to_vec(
        &json!({"method":"budget.release", "params":{"hold_id":ALTERNATE_HOLD}}),
    )
    .unwrap();
    let (_cancel, returned) = owner
        .consumer
        .request_cancellable_with_reply(&tracker, wire, false, options);
    let returned = returned.await.unwrap().into_body();
    assert!(
        cortexkit_role_budget::decode_release_reply(&returned)
            .unwrap()
            .released
    );
    assert_eq!(admission(&harness, ALTERNATE), b);
    assert_eq!(demand(&harness, &b), [b.request_bytes]);
    assert_eq!(
        *settled.lock().unwrap(),
        BTreeSet::from([(ALTERNATE, B, ALTERNATE_ISSUER)])
    );

    let (fresh, runner) = reopen(&harness).await;
    let fresh = fresh.harness();
    fresh.credentials().lock().unwrap().connection_file_path = harness
        .credentials()
        .lock()
        .unwrap()
        .connection_file_path
        .clone();
    let budget = Budget::for_connection(&fresh.credentials()).unwrap();
    budget.replace_catalog(&listing, &owner.consumer);
    let late = b.admission_valid_until + 1;
    let _clock = InjectedClock::set(late as u64);
    let lapsed = crate::account_writer::tick_with_lapsed_grants(fresh.store(), late).unwrap();
    assert_eq!(lapsed.len(), 1);
    let released = assert_released(&fresh);
    assert_eq!(owner.calls.lock().unwrap().len(), 2);
    budget
        .return_lapsed(fresh.store(), lapsed.into_iter().next().unwrap())
        .await;
    assert_eq!(
        *settled.lock().unwrap(),
        BTreeSet::from([(ALTERNATE, B, ALTERNATE_ISSUER)])
    );

    // A delayed and duplicate admission release cannot resettle either hold.
    for _ in 0..2 {
        assert_eq!(release(&runner, ALTERNATE).await["released"], false);
    }
    assert!(
        crate::account_writer::tick_with_lapsed_grants(fresh.store(), late + 1)
            .unwrap()
            .is_empty()
    );
    assert_eq!(assert_released(&fresh), released);
    assert_eq!(admission(&fresh, SOURCE), a);
    assert_eq!(demand(&fresh, &a), [a.request_bytes]);
    assert_current(&fresh, &a);
    let calls = owner.calls.lock().unwrap();
    assert_eq!(calls.len(), 3);
    assert_eq!(calls[1], calls[2]);
    assert_eq!(*owner.call_targets.lock().unwrap(), [ALTERNATE_ISSUER; 3]);
    assert_eq!(original.calls.lock().unwrap().len(), 1);
    assert_eq!(*original.call_targets.lock().unwrap(), [BUDGET_MODULE]);
}

#[tokio::test]
async fn release_while_linked_question_is_open_leaves_the_later_grant_reserved() {
    let _held_replies = HeldReplyTimeout::extend();
    let (subject, runner) = computer_pair().await;
    let harness = subject.harness();
    let source = source_request(&subject).await;
    let (send, receive) = tokio::sync::oneshot::channel();
    let owner = Provider::script(
        &harness,
        strict_owner(),
        vec![
            Reply::Now(allow()),
            Reply::Wait(receive),
            Reply::Now(json!({"released":true})),
        ],
    )
    .await;
    answer(runner.call("route.account_for", &source).await);
    start(&runner, SOURCE).await;
    let a = admission(&harness, SOURCE);
    let params = linked(&source, ALTERNATE, json!([A]));
    let (grant, released) = tokio::join!(runner.call("route.account_for", &params), async {
        wait_for_calls(&owner, 2).await;
        let trace = writer_entry_trace::Trace::default();
        // Dispatch queues a handler task; keep tracing until its writer
        // command has returned, not just until the frame is queued.
        let installed = trace.install();
        let mut reply = harness
            .dispatch(
                runner.request_frame("route.account_release", &json!({"admission_id":ALTERNATE})),
            )
            .await;
        tokio::time::timeout(Duration::from_secs(2), async {
            while !trace.entries().iter().any(|entry| {
                entry.name == "module_adapter::execute_with_error"
                    && entry.account_rows_written == Some(0)
            }) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("release must reach the writer before the Tracker replies");
        drop(installed);
        assert!(
            reply.try_recv().is_err(),
            "cleanup still needs the admission turn"
        );
        send.send(alternate_allow()).unwrap();
        let frame = reply.recv().await.unwrap();
        answer((
            frame.header.ty,
            serde_json::from_slice(&frame.body).unwrap(),
        ))
    });
    assert_eq!(answer(grant)["account"]["credential_id"], B);
    assert_eq!(
        released["release"],
        json!({
            "admission_id":ALTERNATE, "state":null, "released":false, "lease_ended":false,
        })
    );
    let b = admission(&harness, ALTERNATE);
    assert_eq!(b.state, "reserved");
    assert_eq!(demand(&harness, &b), [b.request_bytes]);
    assert_hold(&b, ALTERNATE_HOLD);
    assert!(!holds(&harness, &b));
    assert!(holds(&harness, &a));
    assert_current(&harness, &a);
    assert_eq!(owner.calls.lock().unwrap().len(), 2);

    let lapsed = crate::account_writer::tick_with_lapsed_grants(
        harness.store(),
        b.admission_valid_until + 1,
    )
    .unwrap();
    assert_eq!(lapsed.len(), 1);
    assert_released(&harness);
    Budget::for_connection(&harness.credentials())
        .unwrap()
        .return_lapsed(harness.store(), lapsed.into_iter().next().unwrap())
        .await;
    let calls = owner.calls.lock().unwrap();
    assert_eq!(calls.len(), 3, "{calls:?}");
    assert_eq!(
        calls[2],
        json!({"method":"budget.release", "params":{"hold_id":ALTERNATE_HOLD}})
    );
}
