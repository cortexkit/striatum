use super::super::wait_answer_tests::{assert_wait, capable, opted_in, tracked};
use super::*;

async fn providers(
    subject: &KitSubject,
    older: Vec<Reply>,
    current: Vec<Reply>,
) -> (Provider, Provider, Value, Value) {
    let a = capable();
    let mut b = a.clone();
    b[0]["module_id"] = json!("fixture-replacement-owner");
    let old = Provider::script_with_binding_trace(
        &subject.harness(),
        a.clone(),
        older,
        Some(BindingTrace::default()),
    )
    .await;
    let new = Provider::script_with_binding_trace(
        &subject.harness(),
        b.clone(),
        current,
        Some(BindingTrace::default()),
    )
    .await;
    tracked(subject).observe_catalog(&a, Some(true), &old.consumer);
    (old, new, a, b)
}

#[tokio::test]
async fn superseded_lookup_keeps_the_hold_for_the_original_runs_end() {
    let _held_replies = HeldReplyTimeout::extend();
    for ended_before_reply in [false, true] {
        let (subject, _) = setup(true, false).await;
        let runner = opted_in(&subject, true).await;
        let (respond, in_flight) = tokio::sync::oneshot::channel();
        let (old, new, _, b) = providers(
            &subject,
            vec![
                Reply::Now(no_hold()),
                Reply::Wait(in_flight),
                Reply::Now(has_released()),
            ],
            vec![],
        )
        .await;
        let (_, params) = start(&runner, Reassign).await;
        let budget = tracked(&subject);
        let (answer, ()) = tokio::join!(runner.call("route.account_for", &params), async {
            while calls(&old).len() < 2 {
                old.received.notified().await;
            }
            budget.observe_catalog(&b, Some(true), &new.consumer);
            if ended_before_reply {
                finish(&runner, RUN, "fixture-ends-during-stale-lookup").await;
            }
            respond.send(allow()).unwrap();
        });
        assert_wait(answer);
        no_admission(&subject, "fixture-moved");
        looks_for_hold(&calls(&old)[1]);
        assert!(calls(&new).is_empty());

        if !ended_before_reply {
            assert_eq!(calls(&old).len(), 2, "don't release a live run's hold");
            finish(&runner, RUN, "fixture-ends-after-stale-lookup").await;
        }
        assert_eq!(releases(&old), usize::from(!ended_before_reply));
        if !ended_before_reply {
            assert_eq!(
                calls(&old)[2],
                json!({"method":"budget.release", "params":{"hold_id":HOLD}})
            );
        }
        let records = subject
            .harness()
            .store()
            .account_read(|tx| tx.load_spending_records())
            .unwrap();
        assert!(records.exclusions().is_empty());
        assert_eq!(records.recovered().len(), usize::from(!ended_before_reply));
        if !ended_before_reply {
            let row = &records.recovered()[&(principal(), RUN.into())];
            assert_eq!(row.issuer, BUDGET_MODULE);
            assert_eq!(row.hold_id.as_deref(), Some(HOLD));
        }
        assert!(calls(&new).is_empty());
    }
}

#[tokio::test]
async fn recovery_can_only_extend_a_hold_at_its_original_owner() {
    for replaced in [false, true] {
        let (subject, _) = setup(true, false).await;
        let runner = opted_in(&subject, true).await;
        let mut old_replies = vec![Reply::Now(no_hold()), Reply::Now(allow())];
        if !replaced {
            old_replies.extend([Reply::Refuse("unavailable"), Reply::Now(no_hold())]);
        }
        old_replies.push(Reply::Now(has_released()));
        let (old, new, _, b) = providers(
            &subject,
            old_replies,
            vec![Reply::Now(no_hold()), Reply::Now(no_hold())],
        )
        .await;
        let (_, params) = start(&runner, Reassign).await;
        if replaced {
            let budget = tracked(&subject);
            let consumer = new.consumer.clone();
            budget.before_final_send_for_test({
                let budget = budget.clone();
                move || budget.observe_catalog(&b, Some(true), &consumer)
            });
        }
        assert_wait(runner.call("route.account_for", &params).await);
        no_admission(&subject, "fixture-moved");
        let asked = calls(&old);
        looks_for_hold(&asked[1]);
        if replaced {
            assert_eq!(asked.len(), 2, "no second question to the replaced owner");
            assert!(
                calls(&new).is_empty(),
                "the first attempt does not switch owners"
            );
        } else {
            assert_eq!(asked[2]["params"]["hold_id"], HOLD);
        }

        if replaced {
            assert_wait(runner.call("route.account_for", &params).await);
            no_admission(&subject, "fixture-moved");
            assert!(calls(&new).is_empty(), "{:?}", calls(&new));
        } else {
            let answer = granted(&runner, Reassign, &params).await;
            assert!(answer.get("budget_hold").is_none(), "{answer}");
            assert_eq!(calls(&old)[3]["params"]["hold_id"], HOLD);
        }
        finish(&runner, RUN, "fixture-finish-original").await;
        if !replaced {
            // The granted move can still share this hold until it ends too.
            finish(&runner, "fixture-moved", "fixture-finish-move").await;
        }
        assert_eq!(releases(&old), 1, "{replaced}: {:?}", calls(&old));
        assert_eq!(releases(&new), 0);
    }
}
