//! Synthetic frames for Model Runner and Third-Party Harnesses. They prove
//! Routing's wire behavior, not what a caller or runner does with the replies.

use super::super::describe;
use super::*;
use cortexkit_role_routing::capabilities::COST_NOTHING_EXTRA;

const NOW: u64 = 1_800_000_000_000;
const RESET: u64 = NOW + 150 * 60_000;
const COST: &str = "nothing_extra";
const HARNESS: &str = "Third-Party Harnesses";
const RUNNER: &str = "Model Runner";

#[derive(Default)]
struct Frames(Vec<Value>);

impl Frames {
    async fn record(
        &mut self,
        actor: &str,
        case: &str,
        route: &Route,
        method: &str,
        params: &Value,
    ) -> (FrameType, Value) {
        let request = route.request_frame(method, params);
        let request_body: Value = serde_json::from_slice(&request.body).unwrap();
        let reply = route.harness.handle(request).await;
        let body: Value = serde_json::from_slice(&reply.body).unwrap();
        let reply_type = match reply.header.ty {
            FrameType::Response => "response",
            FrameType::Error => "error",
            other => panic!("{case}: unexpected frame {other:?}: {body}"),
        };
        for bytes in [&request_body, &body].map(|value| serde_json::to_string(value).unwrap()) {
            assert!(!bytes.contains("\"cost_restriction\""), "{case}: {bytes}");
        }
        self.0
            .push(json!({"case":case,"actor":actor,"request":request_body,
            "reply_type":reply_type,"reply":body}));
        (reply.header.ty, body)
    }

    async fn success(
        &mut self,
        actor: &str,
        case: &str,
        route: &Route,
        method: &str,
        params: &Value,
    ) -> Value {
        let (ty, body) = self.record(actor, case, route, method, params).await;
        assert_eq!(ty, FrameType::Response, "{case}: {body}");
        let answer = &body["result"];
        assert!(answer.is_object(), "{case}: {body}");
        assert_eq!(answer.get("cost"), params.get("cost"), "{case}: {body}");
        answer.clone()
    }

    async fn refusal(
        &mut self,
        actor: &str,
        code: &str,
        route: &Route,
        method: &str,
        params: &Value,
    ) -> Value {
        let (ty, body) = self.record(actor, code, route, method, params).await;
        assert_eq!(ty, FrameType::Error, "{code}: {body}");
        assert_eq!(body["code"], code, "{body}");
        assert!(body.get("result").is_none(), "{body}");
        body["detail"].clone()
    }
}

async fn configured() -> KitSubject {
    let subject = KitSubject::for_suite("nothing-extra-frames");
    let mut catalog = fixture::catalog();
    for (model, family) in catalog
        .models
        .iter_mut()
        .zip(["claude", "gpt", "gemini", "grok"])
    {
        model.family = Some(family.into());
    }
    let mut metered = catalog.accounts[0].clone();
    metered.provider = fixture::PRICED_PROVIDER.into();
    metered.serves = vec![metered.provider.clone()];
    metered.method = "apikey".into();
    metered.account_id = "sample-metered-account".into();
    metered.credential_id = "sample-metered-key".into();
    catalog.accounts.push(metered);
    subject
        .configure_consumers(&fixture::consumers())
        .await
        .unwrap();
    subject.configure_catalog(&catalog).await.unwrap();
    subject
        .configure_panel_class("audit", 2, 2, 0)
        .await
        .unwrap();
    subject.harness().edit_config(|config| {
        config["providers"][fixture::PRICED_PROVIDER]["pin_only"] = json!(false);
    });
    subject
}

fn assert_covered_grant(answer: &Value) {
    assert!(
        matches!(
            answer["account"]["credential_id"].as_str(),
            Some("credential-1" | "credential-2")
        ),
        "{answer}"
    );
    assert!(
        !answer["paid_credits"].as_bool().unwrap_or(false),
        "{answer}"
    );
    assert_ne!(answer["reason"]["code"], "paid_credits", "{answer}");
}

async fn capture() -> Value {
    let subject = configured().await;
    let harness = subject.harness();
    let caller = harness.bind(reserved(fixture::CONSUMER), None).await;
    let mut frames = Frames::default();
    let select = json!({"consumer":fixture::SUMMARY,"requirements":{"iq":50},
        "affinity":"sample-summary","cost":COST});
    let selected = frames
        .success(HARNESS, "select", &caller, "route.select", &select)
        .await;
    assert_eq!(
        selected["route"]["provider"],
        fixture::SUBSCRIPTION_PROVIDER,
        "{selected}"
    );
    let mut panel = json!({"class":"audit","consumer":fixture::SUMMARY,
        "seed":"sample-panel","cost":COST});
    for (case, estimate) in [("panel", false), ("estimate", true)] {
        if estimate {
            panel["estimate"] = json!(true);
        }
        let answer = frames
            .success(HARNESS, case, &caller, "route.select_panel", &panel)
            .await;
        let seats = answer["seats"].as_array().unwrap();
        assert_eq!(seats.len(), 2, "{answer}");
        for seat in seats {
            assert_eq!(seat["answer"]["cost"], COST, "{seat}");
            assert_eq!(
                seat["answer"]["route"]["provider"],
                fixture::SUBSCRIPTION_PROVIDER,
                "{seat}"
            );
        }
    }

    let runner = harness
        .bind(
            reserved(selected["runner"]["module"].as_str().unwrap()),
            None,
        )
        .await;
    let direct = json!({"provider":selected["route"]["provider"],"model":selected["route"]["model"],
        "conversation_key":"sample-direct-chat","admission_id":"sample-direct","cost":COST});
    let answer = frames
        .success(
            RUNNER,
            "direct_admission",
            &runner,
            "route.account_for",
            &direct,
        )
        .await;
    assert_covered_grant(&answer);
    let mut inherited = json!({"provider":selected["route"]["provider"],"model":selected["route"]["model"],
        "conversation_key":"sample-decision-chat","admission_id":"sample-decision",
        "decision_id":selected["decision_id"]});
    let answer = frames
        .success(
            RUNNER,
            "decision_admission",
            &runner,
            "route.account_for",
            &inherited,
        )
        .await;
    assert_covered_grant(&answer);

    let mut pinned = select.clone();
    pinned["pin"] = json!(fixture::HOLD_PRICED);
    pinned["pin_fallback"] = json!("route");
    let detail = frames
        .refusal(HARNESS, "pin_unavailable", &caller, "route.select", &pinned)
        .await;
    assert_eq!(detail["reason"], "costs_extra", "{detail}");
    assert!(detail.get("reset_at_ms").is_none(), "{detail}");

    let mut paid_only = select;
    paid_only["eligible_routes"] = json!([{"provider":fixture::PRICED_PROVIDER,"model":"model-a"}]);
    let detail = frames
        .refusal(HARNESS, "no_route", &caller, "route.select", &paid_only)
        .await;
    assert_eq!(detail["reason"], "none_without_extra_cost", "{detail}");
    assert!(detail.get("reset_at_ms").is_none(), "{detail}");
    let metered = json!({"provider":fixture::PRICED_PROVIDER,"model":"model-a",
        "conversation_key":"sample-metered-chat","admission_id":"sample-metered","cost":COST});
    let detail = frames
        .refusal(
            RUNNER,
            "account_unservable",
            &runner,
            "route.account_for",
            &metered,
        )
        .await;
    assert_eq!(detail["reason"], "none_without_extra_cost", "{detail}");
    assert!(detail.get("reset_at_ms").is_none(), "{detail}");

    let mut conflict = direct.clone();
    conflict.as_object_mut().unwrap().remove("cost");
    frames
        .refusal(
            RUNNER,
            "admission_conflict",
            &runner,
            "route.account_for",
            &conflict,
        )
        .await;
    inherited["admission_id"] = json!("sample-refused-decision");
    let mut invalid = inherited.clone();
    invalid["cost"] = json!(COST);
    let detail = frames
        .refusal(
            RUNNER,
            "invalid_request",
            &runner,
            "route.account_for",
            &invalid,
        )
        .await;
    assert_eq!(detail["field"], "cost", "{detail}");
    inherited["decision_id"] = json!("dec_sample_missing");
    frames
        .refusal(
            RUNNER,
            "unknown_decision",
            &runner,
            "route.account_for",
            &inherited,
        )
        .await;

    for account in ["account-1", "account-2"] {
        assert!(subject
            .configure_usage_reading(account, "five_hour", 100, NOW)
            .await
            .unwrap());
    }
    let mut exhausted = direct;
    exhausted["admission_id"] = json!("sample-exhausted");
    exhausted["conversation_key"] = json!("sample-exhausted-chat");
    let detail = frames
        .refusal(
            RUNNER,
            "account_pool_exhausted",
            &runner,
            "route.account_for",
            &exhausted,
        )
        .await;
    assert_eq!(detail["reset_at_ms"], RESET, "{detail}");

    json!({"description":"Synthetic frame bodies for Model Runner and Third-Party Harnesses. They prove Routing's wire behavior, not a caller's or runner's conduct.",
        "frames":frames.0})
}

#[tokio::test]
async fn nothing_extra_frames_match_queued_handlers() {
    let _clock = crate::InjectedClock::set(NOW);
    let _ids = striatum_store::replay::Inputs::new(NOW as i64).install();
    let frames = describe::with_candidate_capabilities(&[COST_NOTHING_EXTRA], capture()).await;
    let fresh = serde_json::to_string_pretty(&frames).unwrap() + "\n";
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("src/routing_v1/conformance_tests/nothing_extra_frames.json");
    if std::env::var_os("UPDATE_NOTHING_EXTRA_FRAMES").is_some() {
        std::fs::write(&path, &fresh).unwrap();
    }
    assert_eq!(std::fs::read_to_string(path).unwrap(), fresh);
}
