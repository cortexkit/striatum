use super::super::wait_answer_tests::{assert_wait, capable, opted_in, tracked};
use super::*;
use striatum_store::{ModelSpendCatalog, ModelSpendLimits, ModelSpendState};

const B: &str = "fixture-replacement-owner";

fn fact(module: &str, limits: ModelSpendLimits) -> ModelSpendState {
    ModelSpendState {
        catalog: Some(ModelSpendCatalog::LimitsKnown),
        owner_module_id: Some(module.into()),
        limits,
        multiple_owners: false,
    }
}

#[derive(Clone, Default)]
struct Saved {
    facts: Arc<Mutex<Vec<ModelSpendState>>>,
    committed: Arc<tokio::sync::Notify>,
}

impl Saved {
    fn attach(subject: &KitSubject, owner: &Provider, limits: ModelSpendLimits) -> Self {
        let this = Self::default();
        let handle = this.clone();
        let harness = subject.harness();
        let store = Arc::clone(harness.store());
        let initial = fact(BUDGET_MODULE, limits);
        store.put_model_spend_state(&initial).unwrap();
        let budget =
            crate::routing_v1::budget::Budget::with_checkpoint_for_test(initial, move |row| {
                store.put_model_spend_state(row).unwrap();
                handle.facts.lock().unwrap().push(row.clone());
                handle.committed.notify_one();
                true
            });
        budget.observe_catalog(&capable(), Some(true), &owner.consumer);
        harness.credentials().lock().unwrap().spending_tracker = budget;
        this
    }

    async fn saw(&self, fact: &ModelSpendState) {
        tokio::time::timeout(Duration::from_secs(2), async {
            while !self.facts.lock().unwrap().contains(fact) {
                self.committed.notified().await;
            }
        })
        .await
        .unwrap_or_else(|_| {
            panic!(
                "missing checkpoint {fact:?}: {:?}",
                self.facts.lock().unwrap()
            )
        });
    }
}

fn none_with_hold() -> Value {
    let mut reply = allow();
    reply["limits"] = json!("none");
    reply
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SwitchAt {
    Placement,
    Lookup,
    BeforeExtension,
}

#[tokio::test]
async fn delayed_allows_do_not_cross_owner_installations() {
    use SwitchAt::*;
    let _held_replies = HeldReplyTimeout::extend();
    for when in [Placement, Lookup, BeforeExtension] {
        for return_to_a in [false, true] {
            let (subject, _) = setup(true, false).await;
            let runner = opted_in(&subject, true).await;
            let a = capable();
            let mut b = a.clone();
            b[0]["module_id"] = json!(B);
            let (respond, in_flight) = tokio::sync::oneshot::channel();
            let mut first = if when == Placement {
                vec![]
            } else {
                vec![Reply::Now(no_hold())]
            };
            first.push(if when == BeforeExtension {
                Reply::Now(none_with_hold())
            } else {
                Reply::Wait(in_flight)
            });
            // A stale admission's hold is disposable; a lookup's belongs to
            // the live run and is not given to the replacement owner.
            if when == Placement {
                first.push(Reply::Now(has_released()));
            }
            if return_to_a {
                first.push(Reply::Now(no_hold()));
            }
            let old =
                Provider::script_tracking_bindings(&subject.harness(), a.clone(), first).await;
            let new = Provider::script_tracking_bindings(
                &subject.harness(),
                b.clone(),
                if return_to_a {
                    vec![]
                } else {
                    vec![Reply::Now(no_hold())]
                },
            )
            .await;
            let saved = Saved::attach(&subject, &old, ModelSpendLimits::Set);
            let params = if when == Placement {
                request("fixture-stale-placement")
            } else {
                start(&runner, Reassign).await.1
            };
            let id = params["admission_id"].as_str().unwrap();
            let harness = subject.harness();
            let before = super::super::spend_kit_tests::effects(&harness).unwrap();
            let target = if return_to_a { BUDGET_MODULE } else { B };
            let budget = tracked(&subject);
            let switch = {
                let budget = budget.clone();
                let (old, new) = (old.consumer.clone(), new.consumer.clone());
                move || {
                    budget.observe_catalog(&b, Some(true), &new);
                    if return_to_a {
                        budget.observe_catalog(&a, Some(true), &old);
                    }
                }
            };
            let unknown = fact(target, ModelSpendLimits::Unknown);
            let answer = if when == BeforeExtension {
                budget.before_final_send_for_test(switch);
                runner.call("route.account_for", &params).await
            } else {
                let (answer, ()) = tokio::join!(runner.call("route.account_for", &params), async {
                    let sent = if when == Placement { 1 } else { 2 };
                    while calls(&old).len() < sent {
                        old.received.notified().await;
                    }
                    switch();
                    saved.saw(&unknown).await;
                    respond.send(none_with_hold()).unwrap();
                });
                answer
            };
            assert_wait(answer);
            no_admission(&subject, id);
            assert_eq!(
                super::super::spend_kit_tests::effects(&harness).unwrap(),
                before
            );
            saved.saw(&unknown).await;
            assert_eq!(
                subject.harness().store().model_spend_state().unwrap(),
                unknown
            );
            assert!(
                calls(&new).is_empty(),
                "the attempt cannot ask its second question at another owner"
            );
            if when == Placement {
                tokio::time::timeout(Duration::from_secs(30), async {
                    while calls(&old).len() < 2 {
                        old.received.notified().await;
                    }
                })
                .await
                .unwrap();
                assert_eq!(releases(&old), 1);
            } else {
                assert_eq!(
                    calls(&old).len(),
                    2,
                    "no extension to A after the installation changes"
                );
                looks_for_hold(&calls(&old)[1]);
            }

            let fresh = request("fixture-fresh-after-replacement");
            let granted = granted(&runner, Reassign, &fresh).await;
            assert!(granted.get("budget_hold").is_none(), "{granted}");
            let after = super::super::spend_kit_tests::effects(&harness).unwrap();
            assert_eq!(after.admission_answers, before.admission_answers + 1);
            let asked = calls(if return_to_a { &old } else { &new });
            assert_eq!(asked.len(), if return_to_a { 3 } else { 1 });
            let question = &asked.last().unwrap()["params"];
            assert_eq!(question["request_id"], fresh["admission_id"]);
            assert!(question.get("hold_id").is_none(), "{question}");

            let restrictive = fact(target, ModelSpendLimits::Set);
            assert_eq!(
                subject.harness().store().model_spend_state().unwrap(),
                restrictive
            );
            let facts = saved.facts.lock().unwrap();
            assert_eq!(facts.last(), Some(&restrictive));
            if when != BeforeExtension {
                assert!(
                    facts.iter().all(|row| row.limits != ModelSpendLimits::None),
                    "{facts:?}"
                );
            }
        }
    }
}

#[tokio::test]
async fn only_loss_of_limits_capability_ends_the_installation() {
    let _held_replies = HeldReplyTimeout::extend();
    use cortexkit_role_budget::{BUDGET_STRICT_PLACEMENT_CAPABILITY, LIMITS_KNOWN_CAPABILITY};

    for changed in [LIMITS_KNOWN_CAPABILITY, BUDGET_STRICT_PLACEMENT_CAPABILITY] {
        let (subject, _) = setup(true, true).await;
        let runner = opted_in(&subject, true).await;
        let (respond, in_flight) = tokio::sync::oneshot::channel();
        let loses_limits = changed == LIMITS_KNOWN_CAPABILITY;
        let mut replies = vec![Reply::Wait(in_flight)];
        if loses_limits {
            replies.push(Reply::Now(has_released()));
        }
        let original = capable();
        let owner =
            Provider::script_tracking_bindings(&subject.harness(), original.clone(), replies).await;
        let saved = Saved::attach(&subject, &owner, ModelSpendLimits::None);
        let budget = tracked(&subject);
        let mut reduced = original.clone();
        reduced[0]["capabilities"]["provides"]
            .as_array_mut()
            .unwrap()
            .retain(|cap| cap != changed);
        let id = "fixture-capability-change";
        let params = request(id);
        let (answer, ()) = tokio::join!(runner.call("route.account_for", &params), async {
            owner.received.notified().await;
            budget.observe_catalog(&reduced, Some(true), &owner.consumer);
            if loses_limits {
                saved
                    .saw(&ModelSpendState {
                        catalog: Some(ModelSpendCatalog::CompleteWithoutProvider),
                        ..Default::default()
                    })
                    .await;
                budget.observe_catalog(&original, Some(true), &owner.consumer);
                saved
                    .saw(&fact(BUDGET_MODULE, ModelSpendLimits::Unknown))
                    .await;
            }
            respond.send(none_with_hold()).unwrap();
        });
        if loses_limits {
            assert_wait(answer);
            no_admission(&subject, id);
            tokio::time::timeout(Duration::from_secs(30), async {
                while calls(&owner).len() < 2 {
                    owner.received.notified().await;
                }
            })
            .await
            .unwrap();
            assert_eq!(releases(&owner), 1);
        } else {
            assert_eq!(answer.0, FrameType::Response, "{}", answer.1);
            assert_eq!(answer.1["result"]["budget_hold"]["hold_id"], HOLD);
        }
        let mut stopped = original;
        stopped[0]["state"] = json!("stopped");
        budget.observe_catalog(&stopped, Some(true), &owner.consumer);
        let next = runner
            .call(
                "route.account_for",
                &request("fixture-after-capability-change"),
            )
            .await;
        if loses_limits {
            assert_wait(next);
            assert_eq!(calls(&owner).len(), 2);
        } else {
            assert_eq!(next.0, FrameType::Response, "{}", next.1);
            assert!(next.1["result"].get("budget_hold").is_none());
            assert_eq!(calls(&owner).len(), 1);
        }
        let word = if loses_limits {
            ModelSpendLimits::Unknown
        } else {
            ModelSpendLimits::None
        };
        assert_eq!(
            subject.harness().store().model_spend_state().unwrap(),
            fact(BUDGET_MODULE, word)
        );
        let writes = saved.facts.lock().unwrap();
        assert_eq!(writes.len(), if loses_limits { 2 } else { 0 }, "{writes:?}");
    }
}
