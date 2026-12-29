use super::super::describe::{with_candidate_capabilities, without_capability};
use super::*;
use striatum_core::route_state_store::DecisionInput;
use striatum_store::{BoundDecision, DecisionKind, SelectionWrite};

fn admission_rows(h: &Harness) -> (i64, i64, i64) {
    h.store()
        .with_writer_for_test(|conn| {
            conn.query_row(
                "SELECT (SELECT count(*) FROM routing_v1_admission),
                    (SELECT count(*) FROM account_admission),
                    (SELECT count(*) FROM account_pin)",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
        })
        .unwrap()
}

fn admission(id: &str) -> Value {
    json!({
        "provider": "media-vendor", "model": "remote", "conversation_key": "job",
        "admission_id": id, "hold_wait_max_s": 0
    })
}

fn alternative(id: &str) -> Value {
    let mut params = admission(id);
    params["other_key"] = json!({"admission_id": "first", "limited_keys": ["opaque-media"]});
    params
}

async fn refused(route: &Route, params: &Value, code: &str, field: Option<&str>) {
    let (frame, reply) = route.call("route.account_for", params).await;
    assert_eq!(frame, FrameType::Error, "{params}: {reply}");
    assert_eq!(reply["code"], code, "{params}: {reply}");
    if let Some(field) = field {
        assert_eq!(reply["detail"]["field"], field, "{params}: {reply}");
    }
}

#[tokio::test]
async fn undeclared_group_refuses_the_member_without_changing_ordinary_admission() {
    let h = setup(vec![engine("remote", false)]);
    let route = h.bind(reserved("colliculus"), None).await;
    let decision = selected(&route, &request()).await;
    let mut params = alternative("first");
    params["decision_id"] = decision["decision_id"].clone();
    without_capability("media_other_key", async {
        refused(&route, &params, "invalid_request", Some("other_key")).await;
        let mut mixed = params.clone();
        mixed["caller"] = json!({"runner": "colliculus"});
        refused(&route, &mixed, "invalid_request", Some("other_key")).await;

        params.as_object_mut().unwrap().remove("other_key");
        let (frame, answer) = route.call("route.account_for", &params).await;
        assert_eq!(frame, FrameType::Response, "{answer}");
        assert_eq!(answer["result"]["account"]["credential_id"], "opaque-media");
        assert_eq!(
            route.call("route.account_for", &params).await,
            (frame, answer)
        );
    })
    .await;
}

#[tokio::test]
async fn invalid_other_key_shapes_name_the_member_before_authorization() {
    let h = setup(vec![engine("remote", false)]);
    let media = h.bind(reserved("colliculus"), None).await;
    let outsider = h.bind(reserved("example-outsider"), None).await;
    with_candidate_capabilities(&["media_other_key"], async {
        let mut params = alternative("bad-shape");
        for keys in [
            json!([]),
            json!((0..65).map(|id| format!("key-{id}")).collect::<Vec<_>>()),
            json!(["same", "same"]),
            json!([""]),
        ] {
            params["other_key"]["limited_keys"] = keys;
            refused(
                &outsider,
                &params,
                "invalid_request",
                Some("other_key.limited_keys"),
            )
            .await;
        }

        let mut params = alternative("bad-shape");
        params["other_key"]["extra"] = json!(true);
        refused(&media, &params, "invalid_request", Some("other_key.extra")).await;

        let mut params = alternative("bad-shape");
        params["mode"] = json!("continue");
        refused(&media, &params, "invalid_request", Some("mode")).await;

        for (incompatible, field) in [
            (
                json!({"mode": "renew", "expected_pin": {"id": "pin", "generation": 1}}),
                "other_key",
            ),
            (
                json!({"mode": "reassign", "expected_pin": {"id": "pin", "generation": 1}}),
                "other_key",
            ),
            (
                json!({"mode": "admit", "fork_of": {"admission_id": "first"}}),
                "other_key",
            ),
            (
                json!({"mode": "admit", "expected_pin": {"id": "pin", "generation": 1}}),
                "other_key",
            ),
        ] {
            let mut params = alternative("bad-shape");
            params
                .as_object_mut()
                .unwrap()
                .extend(incompatible.as_object().unwrap().clone());
            refused(&media, &params, "invalid_request", Some(field)).await;
        }
    })
    .await;
    assert_eq!(admission_rows(&h), (0, 0, 0));
}

#[tokio::test]
async fn media_other_key_and_covered_cost_cannot_share_a_request() {
    let h = setup(vec![engine("remote", false)]);
    let media = h.bind(reserved("colliculus"), None).await;
    let selected = selected(&media, &request()).await;
    let mut params = alternative("mixed-cost");
    params["cost"] = json!("nothing_extra");
    refused(&media, &params, "invalid_request", Some("cost")).await;
    params["decision_id"] = selected["decision_id"].clone();
    let (frame, refusal) = media.call("route.account_for", &params).await;
    assert_eq!(frame, FrameType::Error, "{refusal}");
    assert_eq!(refusal["code"], "invalid_request");
    assert_eq!(refusal["detail"]["field"], "cost");
    assert_eq!(
        refusal["message"],
        "cost is only valid on admission without decision_id"
    );
    assert_eq!(admission_rows(&h), (0, 0, 0));
}

#[tokio::test]
async fn other_key_checks_authenticated_media_caller_then_declared_remote_pair() {
    let h = setup(vec![engine("remote", false), engine("local", true)]);
    h.edit_config(|config| config["runners"] = json!([{"module": "example-runner"}]));
    super::super::consumers::replace_catalog(&json!([
        {"module_id": "colliculus", "nonce_verified": true, "role_declarations": {
            "media-provider/v1": {"engines": [engine("remote", false), engine("local", true)]}
        }},
        {"module_id": "example-host", "nonce_verified": true, "provides": ["agent-host/v1"]}
    ]));
    let runner = h.bind(reserved("example-runner"), None).await;
    let media = h.bind(reserved("colliculus"), None).await;
    let channel = h.reserve_channel();
    let head = h
        .bind_frame(
            json!({
                "op": "route.bind", "route_channel": channel, "epoch": 1,
                "target": {"kind": "management_surface", "module_id": crate::DEFAULT_MODULE_ID},
                "identity": {"project_root": cortexkit_test_support::scratch_root(),
                             "harness": "other-key", "session": "example-session"},
                "principal": reserved("example-relay"),
                "scope": {"owner": reserved("example-host"), "ref": "example-head",
                          "scope_epoch": 7, "kind": "head", "owner_authorized": true}
            }),
            channel,
            1,
        )
        .await;
    with_candidate_capabilities(&["media_other_key"], async {
        let mut params = alternative("not-admitted");
        params["model"] = json!("undeclared");
        for route in [&runner, &head] {
            refused(route, &params, "invalid_request", Some("other_key")).await;
        }
        refused(&media, &params, "account_not_authorized", None).await;
        params["model"] = json!("local");
        refused(&media, &params, "account_not_authorized", None).await;
        params["model"] = json!("remote");
        refused(&media, &params, "invalid_request", Some("other_key")).await;
    })
    .await;
    assert_eq!(admission_rows(&h), (0, 0, 0));
}

#[tokio::test]
async fn other_key_accepts_both_media_selection_surfaces_and_keeps_replay_first() {
    let h = setup(vec![engine("remote", false)]);
    let keys = || vec![key("opaque-media"), key("opaque-backup")];
    h.set_credentials(media_credentials(keys()));
    let route = h.bind(reserved("colliculus"), None).await;
    let legacy = selected(&route, &request()).await;
    let (frame, modern) = route.call("route.select", &request()).await;
    assert_eq!(frame, FrameType::Response, "{modern}");

    with_candidate_capabilities(&["media_other_key"], async {
        let mut alternatives = Vec::new();
        for (i, decision) in [&legacy, &modern["result"]].into_iter().enumerate() {
            let original_id = format!("original-{i}");
            let mut original = admission(&original_id);
            original["decision_id"] = decision["decision_id"].clone();
            let (frame, reply) = route.call("route.account_for", &original).await;
            assert_eq!(frame, FrameType::Response, "{reply}");

            let mut params = alternative(&format!("alternate-{i}"));
            params["decision_id"] = decision["decision_id"].clone();
            params["other_key"] = json!({
                "admission_id": original_id,
                "limited_keys": [reply["result"]["account"]["credential_id"]]
            });
            let credential = if reply["result"]["account"]["credential_id"] == "opaque-media" {
                "opaque-backup"
            } else {
                "opaque-media"
            };
            super::other_key_grant::grant(&h, &route, &params, credential).await;

            let mut conflict = params.clone();
            conflict["admission_id"] = json!(original_id);
            conflict.as_object_mut().unwrap().remove("decision_id");
            refused(&route, &conflict, "admission_conflict", None).await;
            assert_eq!(
                route.call("route.account_for", &original).await,
                (frame, reply)
            );
            alternatives.push((params, credential));
        }

        let mut credentials = media_credentials(keys());
        credentials.engine_clock_offset_ms = 600001;
        h.set_credentials(credentials);
        let (mut expired, credential) = alternatives.remove(0);
        expired["admission_id"] = json!("alternate-after-decision-expired");
        super::other_key_grant::grant(&h, &route, &expired, credential).await;
        expired.as_object_mut().unwrap().remove("other_key");
        expired["admission_id"] = json!("ordinary-after-decision-expired");
        let before = admission_rows(&h);
        refused(&route, &expired, "unknown_decision", None).await;
        assert_eq!(admission_rows(&h), before);
    })
    .await;
}

pub(super) fn record_decision_kind(
    h: &Harness,
    decision: &BoundDecision,
    id: &str,
    module: &str,
    model: &str,
    kind: DecisionKind,
) {
    let mut binding = decision.binding.clone();
    binding.decision_id = id.into();
    binding.runner_module = module.into();
    binding.model = model.into();
    let mut facts = decision.facts.clone();
    facts.kind = kind;
    crate::account_writer::v1_record_selection(
        h.store(),
        &SelectionWrite {
            ledger: &DecisionInput {
                decision_id: Some(id.into()),
                decision_kind: if facts.is_engine() {
                    "engine"
                } else {
                    "single"
                }
                .into(),
                selected_provider_id: Some(binding.provider.clone()),
                selected_model_id: Some(binding.model.clone()),
                score_json: "{}".into(),
                rejected_json: "[]".into(),
                model_chosen_by: Some(facts.chosen_by),
                ..Default::default()
            },
            selected_harness: Some(module),
            provider_identity: None,
            binding: &binding,
            facts: &facts,
            answer_json: "{}",
        },
    )
    .unwrap();
}

#[tokio::test]
async fn other_key_checks_decision_ownership_and_pair_before_work() {
    let h = setup(vec![engine("remote", false), engine("second", false)]);
    let route = h.bind(reserved("colliculus"), None).await;
    let selected = selected(&route, &request()).await;
    let decision = h
        .store()
        .bound_decision(selected["decision_id"].as_str().unwrap())
        .unwrap()
        .unwrap();

    super::super::consumers::replace_catalog(&json!([
        {"module_id": "colliculus", "nonce_verified": true, "role_declarations": {
            "routing/v1": {"consumers": [{"name": "colliculus.search", "kind": "search", "selectors": ["colliculus"]}]},
            "media-provider/v1": {"engines": [engine("remote", false), engine("second", false)]},
            "search-provider/v1": {"routes": [{"provider": "media-vendor", "model": "remote"}]}
        }}
    ]));
    let catalog = json!({
        "catalog_version": 1, "resolved_at_ms": crate::now_ms(),
        "models": {"media-vendor/remote": {
            "existence": "present", "model.type": "search",
            "rate.request.per_request": {"state": "priced", "currency": "USD", "units": 1, "exponent": 3, "per": 1}
        }}
    });
    h.credentials().lock().unwrap().catalog_snapshot = Some(
        crate::fusiform_catalog::decode_catalog_get(&serde_json::to_vec(&catalog).unwrap())
            .unwrap(),
    );
    let (frame, search) = route.call("route.select", &json!({
        "consumer": "colliculus.search", "kind": "search", "privacy": "remote_allowed",
        "requirements": {}, "eligible_routes": [{"provider": "media-vendor", "model": "remote"}]
    })).await;
    assert_eq!(frame, FrameType::Response, "{search}");
    let search_id = search["result"]["decision_id"].as_str().unwrap();

    for (id, module, model, kind) in [
        ("model", "colliculus", "remote", DecisionKind::Model),
        (
            "older-engine",
            "colliculus",
            "remote",
            DecisionKind::Engine { work: None },
        ),
        (
            "foreign-model",
            "example-other",
            "remote",
            DecisionKind::Model,
        ),
        (
            "foreign-engine",
            "example-other",
            "remote",
            decision.facts.kind.clone(),
        ),
        (
            "other-pair-model",
            "colliculus",
            "second",
            DecisionKind::Model,
        ),
        (
            "other-pair-engine",
            "colliculus",
            "second",
            decision.facts.kind.clone(),
        ),
    ] {
        record_decision_kind(&h, &decision, id, module, model, kind);
    }

    with_candidate_capabilities(&["media_other_key"], async {
        let mut params = alternative("not-admitted");
        for id in ["model", "older-engine", search_id] {
            params["decision_id"] = json!(id);
            refused(&route, &params, "invalid_request", Some("other_key")).await;
        }
        for id in [
            "unknown",
            "foreign-model",
            "foreign-engine",
            "other-pair-model",
            "other-pair-engine",
        ] {
            params["decision_id"] = json!(id);
            refused(&route, &params, "unknown_decision", None).await;
        }
    })
    .await;
    assert_eq!(admission_rows(&h), (0, 0, 0));
}
