use super::*;
use cortexkit_role_budget::decode_verdict_ask;
use cortexkit_role_routing::capabilities::ACCOUNT_FOR_OTHER_KEY;
use cortexkit_role_routing_conformance::{
    CheckOutcome, KeySearchBudget, KeySearchBudgetTrace, KeySearchReply,
};

pub(super) struct SearchBudget {
    script: KeySearchBudget,
    _unanswered_deadline: Option<RealVerdictDeadline>,
    questions: Vec<Value>,
    cards: BTreeSet<(String, String)>,
    holds: BTreeMap<String, Value>,
}

impl SearchBudget {
    pub(super) fn strict_placement(&self) -> bool {
        self.script.strict_placement
    }

    pub(super) fn capabilities(&self) -> &[String] {
        &self.script.capabilities
    }

    pub(super) fn answer(&mut self, call: &Value) -> Option<Value> {
        assert_eq!(call["method"], "budget.verdict", "{call}");
        let ask = &call["params"];
        let id = ask["request_id"].as_str().unwrap();
        let key = ask["credential_id"].as_str().unwrap();
        self.questions.push(ask.clone());

        // Moving a running request asks for a new verdict but extends the
        // original hold, whose ID must stay the same.
        let hold_id = if let Some(hold) = ask["hold_id"].as_str() {
            assert!(
                self.holds.iter().any(|(request_id, question)| {
                    question.get("hold_id").is_none()
                        && hold == format!("fixture-key-search/{request_id}")
                }),
                "unknown hold: {ask}"
            );
            hold.to_owned()
        } else {
            format!("fixture-key-search/{id}")
        };
        let grant = || {
            json!({"decision":"allow", "limits":"set", "hold_id":hold_id,
                "hold_expires_at_ms":EXPIRES})
        };
        if let Some(previous) = self.holds.get(id) {
            let current = decode_verdict_ask(ask).unwrap();
            let previous = decode_verdict_ask(previous).unwrap();
            return Some(if current.strict_placement_is_covered_by(Some(&previous)) {
                grant()
            } else {
                json!({"decision":"placement_mismatch"})
            });
        }

        let refusal = self
            .script
            .replies
            .iter()
            .find(|(for_key, _)| for_key == key);
        let (scope, limit_id) = match refusal.map(|(_, reply)| reply) {
            Some(KeySearchReply::OwnLimit) => ("sign_in", key),
            Some(KeySearchReply::OtherKeyLimit(other)) => ("sign_in", other.as_str()),
            Some(KeySearchReply::ProjectLimit) => ("project", "key-search-project"),
            Some(KeySearchReply::NoAnswer) => return None,
            Some(other) => panic!("unhandled spending script reply: {other:?}"),
            None => {
                self.holds.insert(id.into(), ask.clone());
                return Some(grant());
            }
        };
        if ask.get("card").is_none() {
            // The fixture person declines the card. Replaying a question
            // under the same ID does not open a second card.
            self.cards.insert((id.into(), key.into()));
        }
        let mut refusal = json!({"decision":"refuse", "limit":{
            "scope":scope, "id":limit_id, "period":"day", "limit_nanos":100,
            "spent_nanos":100, "resets_at_ms":EXPIRES,
        }});
        if self.strict_placement() {
            refusal["limits"] = json!("set");
        }
        Some(refusal)
    }
}

impl Fixture {
    pub(in crate::routing_v1) fn key_search_trace(&self) -> Option<KeySearchBudgetTrace> {
        let verdicts = self.verdicts.lock().unwrap();
        let search = verdicts.key_search.as_ref()?;
        Some(KeySearchBudgetTrace::new(
            search.questions.clone(),
            search.cards.len(),
        ))
    }
}

pub(in crate::routing_v1) async fn configure_key_search(
    subject: &KitSubject,
    script: &KeySearchBudget,
) -> Result<(), String> {
    let harness = subject.harness();
    let fixture = &harness.kit_spend;
    let first = {
        let mut verdicts = fixture.verdicts.lock().unwrap();
        let unanswered_deadline = script
            .replies
            .iter()
            .any(|(_, reply)| matches!(reply, KeySearchReply::NoAnswer))
            .then(RealVerdictDeadline::keep);
        match verdicts.key_search.as_mut() {
            Some(search) => {
                search.script = script.clone();
                search._unanswered_deadline = unanswered_deadline;
                false
            }
            None => {
                verdicts.key_search = Some(SearchBudget {
                    script: script.clone(),
                    _unanswered_deadline: unanswered_deadline,
                    questions: Vec::new(),
                    cards: BTreeSet::new(),
                    holds: BTreeMap::new(),
                });
                true
            }
        }
    };
    if first {
        let mut catalog = fixture
            .catalog()
            .ok_or("missing key search fixture catalog")?;
        nothing_extra_kit_tests::canonicalize_fixture_families(&mut catalog)?;
        install_panel_families(&harness, &catalog);
        if script
            .capabilities
            .iter()
            .any(|name| name == cortexkit_role_budget::BUDGET_UNPRICED_CAPABILITY)
        {
            // This script supplies its own pricing facts. Drop the fixture's
            // synthetic paid-model rate so that no supplied price means unpriced.
            for mut fact in harness
                .store()
                .get_facts()
                .map_err(|error| error.to_string())?
            {
                if fact.provider_id == fixture::PRICED_PROVIDER {
                    fact.cost_per_m_tok_out = None;
                    harness
                        .store()
                        .upsert_fact(&fact, FactSource::Override)
                        .map_err(|error| error.to_string())?;
                }
            }
        }
        harness.edit_config(|config| {
            let accounts: Vec<_> = catalog
                .accounts
                .iter()
                .map(|account| &account.account_id)
                .collect();
            config["providers"][fixture::PRICED_PROVIDER]["accounts"] =
                json!({"strategy":"ordered", "order":accounts});
        });
        let shared = harness.credentials();
        let mut credentials = shared.lock().unwrap();
        let mut rows = credentials.listed_credentials().to_vec();
        for row in &mut rows {
            if catalog
                .accounts
                .iter()
                .any(|account| account.credential_id == row.id)
            {
                row.charge_basis = cortexkit_claustrum_client::ChargeBasis::MeteredApi;
            }
        }
        credentials.apply_listing(
            &ScopedCredentialListing {
                view: "kit-key-search".into(),
                credentials: rows,
                grant_tuples: crate::broca_credentials::every_permission(),
                ..Default::default()
            },
            crate::now_ms(),
        );
    }
    subject.enable_ordinary_key_search();
    fixture.start_owner(&harness).await?;
    // The capable runner route may have already caused the simulated owner to
    // be installed. Update its declarations without replacing the issuer.
    let owner = fixture.owner.lock().await;
    let (owner, _) = owner.as_ref().ok_or("missing key search fixture owner")?;
    harness
        .credentials()
        .lock()
        .unwrap()
        .spending_tracker
        .replace_catalog(&fixture.owner_modules(), &owner.consumer);
    Ok(())
}

#[tokio::test]
async fn published_key_search_outcomes_match_served_capabilities() {
    assert!(crate::routing_v1::describe::CAPABILITIES.contains(&ACCOUNT_FOR_OTHER_KEY));
    let subject = KitSubject::for_suite("key-search-kit");
    let report = run_suite(&subject).await;
    for name in [
        "key_search_admits_second",
        "key_search_exhaustion",
        "key_search_wider_limit",
        "key_search_another_key_limit",
        "key_search_pinned",
        "key_search_lost_answer",
        "key_search_older_owner",
        "key_search_unknown_or_foreign_admission",
        "key_search_full_list",
        "key_search_provisional",
        "key_search_repeat_after_prior_end",
        "key_search_raised_second",
    ] {
        assert_eq!(
            report.outcome(name),
            Some(&CheckOutcome::Passed),
            "{name}:\n{}",
            report.render()
        );
        eprintln!("{name}: Passed");
    }

    let not_passed: Vec<_> = report
        .checks
        .iter()
        .filter(|check| {
            check.check.starts_with("key_search_") && check.outcome != CheckOutcome::Passed
        })
        .map(|check| (check.check, &check.outcome))
        .collect();
    assert!(not_passed.is_empty(), "{}", report.render());
}

#[tokio::test]
async fn same_pin_renewal_does_not_prevent_provisional_promotion() {
    fn result((ty, reply): (FrameType, Value)) -> Value {
        assert_eq!(ty, FrameType::Response, "{reply}");
        reply["result"].clone()
    }

    crate::routing_v1::describe::with_candidate_capabilities(&[ACCOUNT_FOR_OTHER_KEY], async {
        let subject = KitSubject::for_suite("key-search-renewal");
        subject
            .configure_consumers(&fixture::consumers())
            .await
            .unwrap();
        let mut catalog = fixture::catalog();
        let template = catalog.accounts[0].clone();
        catalog.accounts = ["a", "b"]
            .into_iter()
            .map(|name| {
                let mut account = template.clone();
                account.provider = fixture::PRICED_PROVIDER.into();
                account.serves = vec![account.provider.clone()];
                account.account_id = format!("fixture-renew-account-{name}");
                account.credential_id = format!("fixture-renew-key-{name}");
                account.method = "apikey".into();
                account
            })
            .collect();
        subject.configure_catalog(&catalog).await.unwrap();
        let consumer = subject
            .route(&RouteStamp::unscoped(fixture::CONSUMER))
            .await
            .unwrap();
        let selected = result(consumer.route.call("route.select", &json!({
            "consumer":fixture::SUMMARY, "pin":format!("{}/model-a", fixture::PRICED_PROVIDER),
            "requirements":{"iq":50},
        })).await);
        let module = selected["runner"]["module"].as_str().unwrap();
        let runner = subject
            .route_with_consumer_capabilities(
                &RouteStamp::unscoped(module),
                &[
                    cortexkit_role_routing::SPEND_CHECK_WAIT_CONSUMER,
                    FINAL_ON_RESUME,
                ],
            )
            .await
            .unwrap()
            .unwrap()
            .route;
        assert!(subject
            .configure_key_search_budget(&KeySearchBudget::new(true, vec![]))
            .await
            .unwrap());

        let source = json!({"provider":fixture::PRICED_PROVIDER, "model":"model-a",
            "conversation_key":"fixture-renew-chat", "admission_id":"fixture-renew-source",
            "decision_id":selected["decision_id"],
        });
        let a = result(runner.call("route.account_for", &source).await);
        assert_eq!(a["account"]["credential_id"], "fixture-renew-key-a");
        async fn start(runner: &Route, grant: &Value) {
            let id = grant["admission"]["id"].as_str().unwrap();
            result(runner.call("route.account_observe", &json!({
                "kind":"admission_started", "event_id":format!("start-{id}"), "admission_id":id,
                "run_id":format!("run-{id}"), "served_account_id":grant["account"]["account_id"],
                "credential_id":grant["account"]["credential_id"],
            })).await);
        }
        start(&runner, &a).await;
        let mut linked = source.clone();
        linked["admission_id"] = json!("fixture-renew-alternate");
        linked["other_key"] = json!({"admission_id":a["admission"]["id"],
            "limited_keys":[a["account"]["credential_id"]],
        });
        let b = result(runner.call("route.account_for", &linked).await);
        assert_eq!(b["account"]["credential_id"], "fixture-renew-key-b");

        let mut renew = source;
        renew["admission_id"] = json!("fixture-renew-baseline");
        renew["mode"] = json!("renew");
        renew["expected_pin"] = json!({"id":a["pin"]["id"],"generation":a["pin"]["generation"]});
        let renewed = result(runner.call("route.account_for", &renew).await);
        assert_eq!(
            renewed["account"]["credential_id"],
            a["account"]["credential_id"]
        );
        assert_eq!(renewed["pin"]["id"], a["pin"]["id"]);
        assert_eq!(renewed["pin"]["generation"], a["pin"]["generation"]);

        start(&runner, &b).await;
        subject
            .harness()
            .store()
            .account_read(|tx| {
                let row = tx
                    .admission(&format!("reserved:{module}"), "fixture-renew-alternate")?
                    .unwrap();
                assert_eq!(row.state, "started");
                assert!(row.charged);
                let pin = tx
                    .affinity(&row.principal, &row.conversation_hash, &row.provider)?
                    .unwrap();
                assert_eq!(pin.pin_id, b["pin"]["id"]);
                assert_eq!(pin.credential_id, row.credential_id);
                Ok(())
            })
            .unwrap();
    })
    .await;
}
