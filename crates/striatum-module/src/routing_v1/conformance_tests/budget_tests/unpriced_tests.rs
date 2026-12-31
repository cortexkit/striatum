//! A person must not read an amount that routing made up. When no price is known
//! at all, routing names no estimate, as far as the Spending Tracker accepts that.

use super::account_change_tests::{started, under_pin};
use super::pricing_tests::{set_rates, setup_with_rates};
use super::*;
use cortexkit_role_budget::{decode_verdict_ask, VerdictAsk};

const UNPRICED: &str = "budget-unpriced/v1";
const UNPRICED_EXTEND: &str = "budget-unpriced-extend/v1";
/// The contract's refusal that names `est_cost_nanos`.
const ESTIMATE_REFUSED: &[u8] =
    include_bytes!("../../../../fixtures/budget-unpriced-v1/refusal-malformed.json");

pub(super) fn owner_with(capabilities: &[&str]) -> Value {
    let mut modules = running_owner();
    modules[0]["capabilities"]["provides"]
        .as_array_mut()
        .unwrap()
        .extend(capabilities.iter().map(|name| json!(name)));
    modules
}

async fn unpriced_setup(single_account: bool) -> (KitSubject, Route) {
    setup_with_rates(single_account, [None; 2], &[]).await
}

fn price(subject: &KitSubject) {
    set_rates(
        subject,
        [Some(2.0), Some(3.0)],
        &[("rate.input", 2.0), ("rate.output", 3.0)],
    );
}

fn replace_owner(subject: &KitSubject, owner: &Provider, capabilities: &[&str]) {
    subject
        .harness()
        .credentials()
        .lock()
        .unwrap()
        .spending_tracker
        .replace_catalog(&owner_with(capabilities), &owner.consumer);
}

/// The verdict requests the Spending Tracker got, each read by the contract.
fn asked(owner: &Provider) -> Vec<Value> {
    let calls = owner.calls.lock().unwrap();
    calls
        .iter()
        .map(|call| {
            assert_eq!(call["method"], "budget.verdict");
            let params = call["params"].clone();
            let without = params.get("est_cost_nanos").is_none();
            assert!(params.get("est_covers").is_none(), "{params}");
            let read = decode_verdict_ask(&params).unwrap();
            assert_eq!(matches!(read, VerdictAsk::Unpriced(_)), without, "{params}");
            params
        })
        .collect()
}

fn recorded_estimate(subject: &KitSubject, id: &str) -> Value {
    let row = subject
        .harness()
        .store()
        .account_decisions("serve", 20)
        .unwrap()
        .into_iter()
        .find(|row| row.admission_id.as_deref() == Some(id))
        .unwrap();
    let context: Value = serde_json::from_str(row.context_json.as_deref().unwrap()).unwrap();
    context["spend_estimate"].clone()
}

#[tokio::test]
async fn an_unknown_price_is_left_out_and_the_limit_still_decides() {
    let (subject, runner) = unpriced_setup(true).await;
    let owner = Provider::register(
        &subject.harness(),
        owner_with(&[UNPRICED]),
        vec![
            Some(json!({"decision":"refuse","limit":limit()})),
            Some(allow()),
        ],
    )
    .await;
    let params = request("fixture-unpriced");
    let (ty, refused) = runner.call("route.account_for", &params).await;
    assert_eq!(ty, FrameType::Error, "{refused}");
    assert_eq!(refused["code"], "spend_limit_reached", "{refused}");
    let (ty, answer) = runner.call("route.account_for", &params).await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    assert_eq!(
        answer["result"]["budget_hold"],
        json!({"hold_id":HOLD,"expires_at_ms":EXPIRES,"owner":BUDGET_MODULE})
    );
    let asked = asked(&owner);
    assert_eq!(asked.len(), 2);
    for ask in &asked {
        assert!(ask.get("est_cost_nanos").is_none(), "{ask}");
        assert_eq!(ask["request_id"], "fixture-unpriced");
        assert_eq!(ask["kind"], "model");
        assert_eq!(ask["credential_id"], "credential-1");
    }
    assert_eq!(
        recorded_estimate(&subject, "fixture-unpriced"),
        json!({"rule":"unpriced"})
    );
}

#[tokio::test]
async fn first_placement_rechecks_an_absent_price_without_blocking_a_still_unpriced_model() {
    let _held_replies = HeldReplyTimeout::extend();
    for (capabilities, first_cost) in [(&[][..], Some(1)), (&[UNPRICED][..], None)] {
        for becomes_priced in [false, true] {
            let (subject, runner) = unpriced_setup(true).await;
            let (verdict, waiting) = tokio::sync::oneshot::channel();
            let owner = Provider::script(
                &subject.harness(),
                owner_with(capabilities),
                vec![Reply::Wait(waiting), Reply::Now(allow())],
            )
            .await;
            let id = "fixture-price-at-first-grant";
            let params = request(id);
            let (first, ()) = tokio::join!(runner.call("route.account_for", &params), async {
                owner.received.notified().await;
                let questions = asked(&owner);
                assert_eq!(questions.len(), 1);
                assert_eq!(questions[0]["est_cost_nanos"].as_u64(), first_cost);
                if becomes_priced {
                    price(&subject);
                }
                // Only the second answer needs a hold; a stale allowance with
                // no hold is still not authority to commit at a new price.
                verdict.send(json!({"decision":"allow"})).unwrap();
            });

            if becomes_priced {
                assert_eq!(first.0, FrameType::Error, "{}", first.1);
                assert!(
                    first.1["message"]
                        .as_str()
                        .unwrap()
                        .contains("price changed"),
                    "{}",
                    first.1
                );
                no_admission(&subject, id);
                let committed = runner.call("route.account_for", &params).await;
                assert_eq!(committed.0, FrameType::Response, "{}", committed.1);
                assert_eq!(committed.1["result"]["budget_hold"]["hold_id"], HOLD);
                let questions = asked(&owner);
                assert_eq!(questions.len(), 2, "{questions:?}");
                assert_eq!(questions[1]["request_id"], id);
                assert!(questions[1]["est_cost_nanos"].as_u64().unwrap() > 1);
            } else {
                assert_eq!(first.0, FrameType::Response, "{}", first.1);
                assert_eq!(runner.call("route.account_for", &params).await, first);
                assert_eq!(asked(&owner).len(), 1);
            }
        }
    }
}

#[tokio::test]
async fn a_known_price_is_always_named() {
    let (subject, runner) = unpriced_setup(true).await;
    price(&subject);
    let owner = Provider::register(
        &subject.harness(),
        owner_with(&[UNPRICED, UNPRICED_EXTEND]),
        vec![Some(allow())],
    )
    .await;
    let (ty, answer) = runner
        .call("route.account_for", &request("fixture-priced"))
        .await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    let named = asked(&owner)[0]["est_cost_nanos"].as_u64().unwrap();
    assert!(named > 1, "{named}");
    assert_eq!(
        recorded_estimate(&subject, "fixture-priced")["cost_nanos"],
        named
    );
}

#[tokio::test]
async fn an_extension_leaves_it_out_only_with_its_own_capability() {
    for (capabilities, first, extension) in [
        (&[][..], Some(1), Some(1)),
        (&[UNPRICED_EXTEND], Some(1), Some(1)),
        (&[UNPRICED], None, Some(1)),
        (&[UNPRICED, UNPRICED_EXTEND], None, None),
    ] {
        let (subject, runner) = unpriced_setup(false).await;
        let mut capabilities = capabilities.to_vec();
        capabilities.push(cortexkit_role_budget::BUDGET_RUN_ESTIMATE_CAPABILITY);
        let owner = Provider::register(
            &subject.harness(),
            owner_with(&capabilities),
            vec![Some(allow()), Some(allow())],
        )
        .await;
        let (_, moved) = start_continuation(&runner, "fixture-unpriced-run").await;
        let (ty, answer) = runner.call("route.account_for", &moved).await;
        assert_eq!(ty, FrameType::Response, "{answer}");
        let asked = asked(&owner);
        assert_eq!(asked.len(), 2);
        assert!(asked[0].get("hold_id").is_none());
        assert_eq!(asked[1]["hold_id"], HOLD);
        let named = |ask: &Value| {
            ask.get("est_cost_nanos")
                .map(|nanos| nanos.as_u64().unwrap())
        };
        assert_eq!(named(&asked[0]), first, "{capabilities:?}");
        assert_eq!(named(&asked[1]), extension, "{capabilities:?}");
        assert_eq!(
            asked[1]["request_id"],
            super::paid_move_tests::extension_id(
                "fixture-unpriced-run",
                "continuation",
                "fixture-move",
                &asked[1],
                None,
            ),
            "the fallback minimum is not a quoted price: {capabilities:?}"
        );
    }
}

/// A repeated request id must stay without an estimate. Routing may have
/// restarted since it asked, so only the refusal tells it.
#[tokio::test]
async fn a_renewal_stays_without_an_estimate_when_the_price_is_known_by_then() {
    let (subject, runner) = unpriced_setup(false).await;
    let owner = Provider::script(
        &subject.harness(),
        owner_with(&[UNPRICED]),
        vec![
            Reply::Now(allow()),
            Reply::RefuseWire(ESTIMATE_REFUSED),
            Reply::Now(allow()),
        ],
    )
    .await;
    let first = started(&runner).await;
    price(&subject);
    let (ty, renewed) = runner
        .call(
            "route.account_for",
            &under_pin("fixture-renewed", "renew", &first),
        )
        .await;
    assert_eq!(ty, FrameType::Response, "{renewed}");
    assert_eq!(renewed["result"]["budget_hold"], first["budget_hold"]);
    let asked = asked(&owner);
    assert_eq!(asked.len(), 3);
    assert!(asked[1]["est_cost_nanos"].as_u64().unwrap() > 1);
    assert!(asked[2].get("est_cost_nanos").is_none());
    for ask in &asked {
        assert_eq!(ask["request_id"], "fixture-run");
    }
    assert!(crate::logging::take_operator_warnings()
        .iter()
        .all(|line| !line.contains("budget/v1 owner unavailable")));
}

/// An open card is asked about with the same question, unless an older Spending
/// Tracker has taken over that can't read it.
#[tokio::test]
async fn an_open_card_keeps_its_question_until_the_owner_cannot_read_it() {
    let (subject, runner) = unpriced_setup(true).await;
    let pending = json!({"decision":"pending","limit":limit(),"card_id":"fixture-card"});
    let owner = Provider::register(
        &subject.harness(),
        owner_with(&[UNPRICED]),
        vec![Some(pending.clone()), Some(pending), Some(allow())],
    )
    .await;
    let params = request("fixture-unpriced-card");
    for _ in 0..2 {
        let (ty, paused) = runner.call("route.account_for", &params).await;
        assert_eq!(ty, FrameType::Error, "{paused}");
        assert_eq!(paused["detail"]["card_id"], "fixture-card", "{paused}");
        price(&subject);
    }
    replace_owner(&subject, &owner, &[]);
    let (ty, answer) = runner.call("route.account_for", &params).await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    let asked = asked(&owner);
    assert_eq!(asked.len(), 3);
    assert!(asked[0].get("est_cost_nanos").is_none());
    assert_eq!(asked[1], asked[0]);
    assert_eq!(asked[2]["est_cost_nanos"], 1);
    assert_eq!(
        recorded_estimate(&subject, "fixture-unpriced-card"),
        json!({"rule":"unpriced_minimum","cost_nanos":1})
    );
}
