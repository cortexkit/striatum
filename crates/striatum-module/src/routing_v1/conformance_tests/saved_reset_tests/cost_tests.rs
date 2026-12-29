use super::*;
use crate::routing_v1::describe;
use cortexkit_role_routing::capabilities::COST_NOTHING_EXTRA;

#[tokio::test]
async fn restricted_admission_preserves_named_rule_after_last_percent_retry() {
    let _clock = crate::InjectedClock::set(NOW);
    let mut rig = Rig::new(&[FIRST]).await;
    describe::with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
        let (frame, selection) = rig
            .owner
            .call(
                "route.select",
                &json!({
                    "consumer":fixture::SUMMARY, "requirements":{"iq":50},
                    "pin":format!("{PROVIDER}/{MODEL}"), "cost":"nothing_extra",
                }),
            )
            .await;
        assert_eq!(frame, FrameType::Response, "{selection}");
        let id = &selection["result"]["decision_id"];

        rig.read(Reading::new(FIRST, NOW, 99.4));
        for with_caller in [false, true] {
            let key = if with_caller {
                "caller-last-percent"
            } else {
                "v1-last-percent"
            };
            let mut request = rig.request(key);
            request["decision_id"] = id.clone();
            if with_caller {
                request["caller"] = json!({"runner":"broca"});
            }
            rig.switch("by_hand");
            refused(&rig.ask(&request).await);
            rig.switch("when_work_stops");
            let answer = rig.ask(&request).await;
            given(&answer, FIRST);
            let grant = &answer.1["result"];
            assert!(
                grant["pin"]["id"]
                    .as_str()
                    .unwrap()
                    .starts_with("cost_nothing_extra:pin_"),
                "{grant}"
            );
            assert!(grant.get("cost").is_none(), "{grant}");
            assert!(!grant["paid_credits"].as_bool().unwrap_or(false), "{grant}");
            let row = rig
                .harness
                .store()
                .account_decision(id_for_admission(&rig, key).as_str())
                .unwrap()
                .unwrap();
            let recorded: Value = serde_json::from_str(&row.decision_json).unwrap();
            assert_eq!(
                recorded["cost_restriction"],
                json!({"rule":"nothing_extra","source":{"kind":"decision","id":id}})
            );
        }
        rig.no_question();
    })
    .await;
}

fn id_for_admission(rig: &Rig, key: &str) -> String {
    crate::account_state::open_preflight_admission(
        rig.harness.store(),
        "reserved:broca",
        key,
        NOW as i64,
    )
    .unwrap()
    .unwrap()
    .decision_id
}
