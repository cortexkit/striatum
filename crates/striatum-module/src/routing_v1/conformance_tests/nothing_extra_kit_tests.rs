use super::*;
use cortexkit_role_routing::{
    account::{AccountForAnswer, AccountReasonCode},
    capabilities::{COST_NOTHING_EXTRA, SELECT_PANEL_ESTIMATE},
    wire::read_reply,
};
use cortexkit_role_routing_conformance::{CheckOutcome, ContinueCredential};
use striatum_core::model_facts::GrandFamily;

pub(super) fn configure_paid_overage(harness: &Harness, credential: &str) -> Result<(), String> {
    let mut catalog = harness
        .kit_spend
        .catalog()
        .ok_or("missing fixture catalog")?;
    let account = catalog
        .accounts
        .iter()
        .find(|a| a.credential_id == credential)
        .ok_or_else(|| format!("no fixture account for {credential}"))?;
    let now = account_selection::now_ms();
    let window = |minutes: i64| {
        json!({"usedPercent":100.0,"windowMinutes":minutes,
            "resetsAt":account_selection::rfc3339(now + minutes * 30_000)})
    };
    let reading = json!({
        "provider":QUOTA_SOURCE, "apiProvider":account.provider, "account":account.account_id,
        "source":"vault", "fetchedAt":account_selection::rfc3339(now),
        "usage":{"primary":window(300),"secondary":window(10_080)},
        "spend":[{"id":"credits","spendable":true,
            "remaining":{"minor":5_000,"exponent":2,"unit":"USD"}}],
    });
    harness.edit_config(|config| config["accounts"]["paid_credits"] = json!(true));
    harness
        .kit_paid_overage
        .lock()
        .unwrap()
        .insert(credential.to_owned(), reading);
    // Keep the fixture's family groupings, but use canonical labels so the
    // store's startup validation accepts them when the router restarts.
    canonicalize_fixture_families(&mut catalog)?;
    harness.kit_spend.remember_catalog(&catalog);
    restore_paid_overage(harness, &catalog)
}

fn canonicalize_fixture_families(catalog: &mut Catalog) -> Result<(), String> {
    let labels: BTreeSet<_> = catalog
        .models
        .iter()
        .filter_map(|m| m.family.clone())
        .collect();
    let mut unused = GrandFamily::ALL
        .into_iter()
        .map(GrandFamily::as_str)
        .filter(|family| !labels.contains(*family));
    let mut replacements = BTreeMap::new();
    for label in &labels {
        if GrandFamily::from_wire(label).is_none() {
            let family = unused.next().ok_or("too many distinct fixture families")?;
            replacements.insert(label.as_str(), family);
        }
    }
    for model in &mut catalog.models {
        if let Some(family) = model
            .family
            .as_deref()
            .and_then(|label| replacements.get(label))
        {
            model.family = Some((*family).to_owned());
        }
    }
    Ok(())
}

pub(super) fn restore_paid_overage(harness: &Harness, catalog: &Catalog) -> Result<(), String> {
    let overage = harness.kit_paid_overage.lock().unwrap();
    if overage.is_empty() {
        return Ok(());
    }
    install_panel_families(harness, catalog);
    let now = account_selection::now_ms();
    let readings: Vec<_> = catalog
        .accounts
        .iter()
        .filter_map(|a| overage.get(&a.credential_id))
        .map(|reading| {
            // The refreshed roster comes with new readings. Publish another
            // observation of the same exhausted allowance and credit balance.
            let mut reading = reading.clone();
            reading["fetchedAt"] = json!(account_selection::rfc3339(now));
            reading
        })
        .collect();
    account_quota::apply_provider_reply(
        &mut crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap(),
        QUOTA_SOURCE,
        &serde_json::to_vec(&json!({"result":readings})).unwrap(),
        now,
    )
    .map_err(|error| error.to_string())?;
    Ok(())
}

pub(super) async fn restart(subject: &KitSubject) -> Result<(), String> {
    let old = subject.harness();
    // All kit requests have finished before copying either database. Keep old
    // routes closed after the handoff so they cannot write to the old store.
    let mut restarted = old.kit_restarted.write().await;
    let source = old.dir.clone();
    let (scratch, store) = tokio::task::spawn_blocking(move || {
        let scratch = cortexkit_test_support::ScratchDir::new("routing-kit-restart");
        // VACUUM INTO includes commits still in SQLite's write-ahead log.
        for file in ["store.db", "history.db"] {
            rusqlite::Connection::open(source.join(file))
                .and_then(|conn| {
                    conn.execute("VACUUM INTO ?1", [scratch.join(file).to_str().unwrap()])
                })
                .map_err(|error| error.to_string())?;
        }
        let descriptor = striatum_store::dev_descriptor(
            DEFAULT_MODULE_ID,
            scratch.join("store.db").to_string_lossy(),
        );
        let store = striatum_store::SqliteRouteStateStore::open(&descriptor)
            .map_err(|error| error.to_string())?;
        Ok::<_, String>((scratch, Arc::new(store)))
    })
    .await
    .map_err(|error| error.to_string())??;

    let mut new = Harness::with_store(scratch, store);
    new.kit_template = old.kit_template.clone();
    new.kit_spend = old.kit_spend.clone();
    *new.kit_paid_overage.get_mut().unwrap() = old.kit_paid_overage.lock().unwrap().clone();
    *new.kit_request_now_ms.get_mut().unwrap() = *old.kit_request_now_ms.lock().unwrap();
    *new.selection_profiles.lock().unwrap() = old.selection_profiles.lock().unwrap().clone();
    new.edit_config(|config| *config = old.config.lock().unwrap().clone());

    // The fixture stands in for Vault, the runner catalog and Usage Limits.
    // Their inputs stay available while the router starts its own caches anew.
    let mut credentials = old.credentials().lock().unwrap().clone();
    credentials.spending_tracker = Default::default();
    new.set_credentials(credentials);
    new.kit_spend.reconnect_owner(&new).await?;
    let mut quota = crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap();
    let mut refreshed = AccountQuotaState::default();
    if let Some(listing) = &quota.binding_listing {
        account_quota::apply_roster_listing(&mut refreshed, listing, account_selection::now_ms());
    }
    refreshed.readings = quota.readings.clone();
    *quota = refreshed;
    *subject.harness.lock().unwrap() = Arc::new(new);
    *restarted = true;
    Ok(())
}

const CHECK_NAMES: [&str; 8] = [
    "nothing_extra_select",
    "nothing_extra_pinned",
    "nothing_extra_panel",
    "nothing_extra_unknown_decision",
    "nothing_extra_admission",
    "nothing_extra_renewal",
    "nothing_extra_continuation",
    "nothing_extra_restart",
];

#[tokio::test]
async fn published_nothing_extra_checks_pass_when_served() {
    use super::super::describe;
    describe::with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
        assert!(describe::capabilities().contains(&SELECT_PANEL_ESTIMATE));
        let report = run_suite(&KitSubject::for_suite("nothing-extra-kit")).await;
        for check in &report.checks {
            match check.outcome {
                CheckOutcome::Passed => (),
                CheckOutcome::NotApplicable { .. } if NOT_APPLICABLE.contains(&check.check) => (),
                _ => eprintln!("{}: {:?}", check.check, check.outcome),
            }
        }
        for name in CHECK_NAMES {
            assert_eq!(report.outcome(name), Some(&CheckOutcome::Passed), "{name}");
        }
    })
    .await;
}

#[tokio::test]
async fn published_nothing_extra_checks_do_not_apply_when_undeclared() {
    super::super::describe::without_capability(COST_NOTHING_EXTRA, async {
        let report = run_suite(&KitSubject::for_suite("nothing-extra-undeclared")).await;
        for name in CHECK_NAMES {
            assert_eq!(
                report.outcome(name),
                Some(&CheckOutcome::NotApplicable {
                    reason: format!("router does not declare {COST_NOTHING_EXTRA}")
                }),
                "{name}"
            );
        }
    })
    .await;
}

#[tokio::test]
async fn undeclared_handlers_refuse_cost_by_name() {
    let subject = KitSubject::for_suite("nothing-extra-member");
    subject
        .configure_consumers(&fixture::consumers())
        .await
        .unwrap();
    subject
        .configure_catalog(&fixture::catalog())
        .await
        .unwrap();
    let harness = subject.harness();
    let consumer = harness.bind(reserved(fixture::CONSUMER), None).await;
    let runner = harness.bind(reserved(fixture::RUNNER_ONE), None).await;
    super::super::describe::without_capability(COST_NOTHING_EXTRA, async {
        for (route, method, mut params) in [
            (
                &consumer,
                "route.select",
                json!({"consumer":fixture::SUMMARY,"requirements":{"iq":50}}),
            ),
            (
                &consumer,
                "route.select_panel",
                json!({"consumer":fixture::SUMMARY,"class":"audit"}),
            ),
            (
                &runner,
                "route.account_for",
                admission_request("undeclared"),
            ),
        ] {
            for cost in [Value::Null, json!("nothing_extra")] {
                params["cost"] = cost;
                let (ty, reply) = route.call(method, &params).await;
                assert_eq!(ty, FrameType::Error, "{method}: {reply}");
                assert_eq!(reply["code"], "invalid_request", "{method}: {reply}");
                assert_eq!(reply["detail"]["field"], "cost", "{method}: {reply}");
            }
        }
    })
    .await;
}

fn admission_request(id: &str) -> Value {
    json!({"provider":fixture::SUBSCRIPTION_PROVIDER,"model":"model-c",
        "conversation_key":id,"admission_id":id,"initial_input_bytes":4096})
}

async fn admit(runner: &KitRoute, id: &str) -> AccountForAnswer {
    let reply = runner
        .request("route.account_for", &admission_request(id))
        .await
        .unwrap();
    let Reply::Response(body) = reply else {
        panic!("{id}: {reply:?}")
    };
    read_reply(body.as_bytes()).unwrap()
}

#[tokio::test]
async fn ordinary_admission_uses_real_overage_after_refresh_and_restart() {
    let subject = KitSubject::for_suite("nothing-extra-overage");
    let catalog = fixture::catalog();
    subject
        .configure_consumers(&fixture::consumers())
        .await
        .unwrap();
    subject.configure_catalog(&catalog).await.unwrap();
    let old = subject.harness();
    old.kit_spend.start_owner(&old).await.unwrap();
    assert!(subject
        .configure_paid_overage("credential-2")
        .await
        .unwrap());
    let roster = catalog
        .accounts
        .into_iter()
        .map(|account| ContinueCredential::new(account, vec!["model-c".into()]))
        .collect::<Vec<_>>();
    subject
        .configure_continue_credentials(&roster)
        .await
        .unwrap();

    let stamp = RouteStamp::unscoped(fixture::RUNNER_ONE);
    let old_runner = subject.route(&stamp).await.unwrap();
    let included = admit(&old_runner, "included").await;
    assert_eq!(included.account.credential_id, "credential-1");
    assert!(included.budget_hold.is_none());
    assert!(old.kit_spend.questions().await.unwrap().is_empty());

    // Both logins stay listed; only the allowance on the first changes.
    assert!(subject
        .configure_usage_reading("account-1", "five_hour", 100, crate::now_ms())
        .await
        .unwrap());
    let paid = admit(&old_runner, "paid-before-restart").await;
    assert_overage(&paid);
    let questions = old.kit_spend.questions().await.unwrap();
    assert_eq!(
        questions,
        [cortexkit_role_routing_conformance::SpendingQuestion::new(
            "credential-2",
            false
        )]
    );

    assert!(subject.restart_for_spending_limits().await.unwrap());
    let new = subject.harness();
    assert!(!Arc::ptr_eq(old.store(), new.store()));
    assert!(Arc::ptr_eq(&old.kit_spend, &new.kit_spend));
    assert!(old_runner
        .request("role.describe", &json!({}))
        .await
        .is_err());
    drop(old_runner);
    drop(old);
    let runner = subject.route(&stamp).await.unwrap();
    assert!(Arc::ptr_eq(&runner.route.harness, &new));
    assert_eq!(new.kit_spend.questions().await.unwrap().len(), 1);
    let replay = admit(&runner, "paid-before-restart").await;
    assert_eq!(
        serde_json::to_value(replay).unwrap(),
        serde_json::to_value(paid).unwrap()
    );
    assert_eq!(new.kit_spend.questions().await.unwrap(), questions);
    let after = admit(&runner, "paid-after-restart").await;
    assert_overage(&after);
    let after_questions = new.kit_spend.questions().await.unwrap();
    assert_eq!(
        after_questions,
        [questions[0].clone(), questions[0].clone()]
    );
}

fn assert_overage(answer: &AccountForAnswer) {
    assert_eq!(answer.account.credential_id, "credential-2", "{answer:?}");
    // The v1 adapter forwards the allocation reason, not the allocator's
    // internal charge flag. A budget hold proves it reached the spending owner.
    assert_eq!(
        answer.reason.code,
        AccountReasonCode::Other("paid_credits".into()),
        "{answer:?}"
    );
    assert!(answer.budget_hold.is_some(), "{answer:?}");
}
