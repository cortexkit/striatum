//! Operator-operation tests cover recorded decision inspection and targeted recovery.

use super::*;

#[tokio::test]
async fn clear_cooldown_accepts_stored_and_work_variant_keys_and_clears_base_variants() {
    const BASE: &str = "alibaba-token-plan/qwen3.8-max-preview";
    let rig = Rig::new("clear-variant-cooldown");
    let store = Arc::new(rig.open_store());
    let variant = format!("{BASE}/xhigh");
    let until = now_ms() as f64 + 1_800_000.0;
    for key in [variant.clone(), format!("{BASE}:xhigh"), BASE.into()] {
        for route in [BASE, variant.as_str()] {
            store
                .update_route_state(
                    route,
                    BASE,
                    &striatum_core::RouteStateUpdate {
                        cooldown_until: Some(until),
                        wall_class: Some(RouteWallClass::Quota),
                        ..Default::default()
                    },
                )
                .unwrap();
        }
        let response = run_route_wire_request(
            &store,
            json!({
                "method": ROUTE_CLEAR_COOLDOWN_OP, "params": {"routeKey": key}
            }),
        )
        .await;
        assert_eq!(
            response.header.ty,
            FrameType::Response,
            "{:?}",
            response.body
        );
        let body: serde_json::Value = serde_json::from_slice(&response.body).unwrap();
        let rows = body["result"]["clearedRoutes"].as_array().unwrap();
        assert!(rows
            .iter()
            .any(|row| row["routeKey"] == variant && row["clearedCooldownUntil"] == until));
        let snapshot = store.build_snapshot(now_ms() as f64).unwrap();
        assert_eq!(
            snapshot.by_route[&striatum_core::RouteId::from_parts(
                "alibaba-token-plan",
                "qwen3.8-max-preview",
                Some("xhigh")
            )
            .to_owned_id()]
                .cooldown_until,
            None
        );
        if key == BASE {
            assert_eq!(rows.len(), 2);
            assert_eq!(
                snapshot.by_route[&striatum_core::RouteId::from_parts(
                    "alibaba-token-plan",
                    "qwen3.8-max-preview",
                    None
                )
                .to_owned_id()]
                    .cooldown_until,
                None
            );
        } else {
            assert_eq!(rows.len(), 1);
            assert_eq!(
                snapshot.by_route[&striatum_core::RouteId::from_parts(
                    "alibaba-token-plan",
                    "qwen3.8-max-preview",
                    None
                )
                .to_owned_id()]
                    .cooldown_until,
                Some(until)
            );
        }
    }
}

#[tokio::test]
async fn route_clear_cooldown_refuses_unknown_route_key() {
    let rig = Rig::new("clear-cooldown-unknown");
    let store = Arc::new(rig.open_store());
    let response = run_route_wire_request(
        &store,
        json!({
            "method": ROUTE_CLEAR_COOLDOWN_OP,
            "params": { "routeKey": "unknown/model" },
        }),
    )
    .await;
    assert_eq!(response.header.ty, FrameType::Error);
    let body: serde_json::Value = serde_json::from_slice(&response.body).unwrap();
    assert_eq!(body["code"], "unknown_route");
    assert!(body["message"].as_str().unwrap().contains("unknown/model"));
}

#[tokio::test]
async fn route_clear_cooldown_refuses_both_typed_targets_without_touching_other_scopes() {
    let rig = Rig::new("clear-colliding-routes");
    let store = Arc::new(rig.open_store());
    let at = now_ms() as i64;
    let route = "fixture/branch/small";
    for (index, capacity) in ["fixture/branch", "fixture/branch/small", "wrong/branch"]
        .into_iter()
        .enumerate()
    {
        store
            .update_route_state(
                route,
                capacity,
                &striatum_core::RouteStateUpdate {
                    observed_at_ms: Some(at),
                    cooldown_until: Some((at + 50000 + index as i64) as f64),
                    ..Default::default()
                },
            )
            .unwrap();
    }
    store
        .record_account_route_fence(&striatum_store::AccountRouteFence {
            provider: "fixture".into(),
            credential_id: "fixture-login".into(),
            model: "branch".into(),
            until_ms: at + 60_000,
            decision_id: "fixture-quota".into(),
            recorded_at: at,
        })
        .unwrap();
    store
        .pool_wall(
            "fixture",
            "fixture-login",
            striatum_store::PoolWallKind::Billing,
            at + 60_000,
            "fixture billing",
            at,
        )
        .unwrap();
    store.with_writer_for_test(|conn| conn.execute("INSERT INTO model_retired_block(provider,model,observed_at_ms,provider_code) VALUES ('fixture','branch',?1,'retired')",[at])).unwrap();
    let scope = || {
        store.with_reader_for_test(|conn| {
        conn.query_row("SELECT json_array(
             (SELECT count(*) FROM model_route_state WHERE route_key=?1),
             (SELECT count(*) FROM block WHERE source_present=1 AND kind IN ('route','account_route','pool_billing') AND provider='fixture'),
             (SELECT count(*) FROM model_retired_block WHERE provider='fixture'),
             (SELECT count(*) FROM model_facts WHERE route_key=?1))", [route], |row| row.get::<_,String>(0))
    }).unwrap()
    };
    let before = store.build_snapshot_at_for_test(at as f64, at).unwrap();
    let before_scope = scope();
    assert_eq!(before_scope, "[3,5,1,0]");
    let response = run_route_wire_request(
        &store,
        json!({
            "method":ROUTE_CLEAR_COOLDOWN_OP,"params":{"routeKey":route},
        }),
    )
    .await;
    assert_eq!(response.header.ty, FrameType::Error);
    let body: serde_json::Value = serde_json::from_slice(&response.body).unwrap();
    assert_eq!(body["code"], "invalid_request");
    assert!(body["message"].as_str().unwrap().contains("ambiguous"));
    assert_eq!(scope(), before_scope);
    assert_eq!(
        store.build_snapshot_at_for_test(at as f64, at).unwrap(),
        before
    );
}

#[tokio::test]
async fn route_explain_by_send_id_returns_recorded_rejections_verbatim() {
    let rig = Rig::new("route-explain-send-id");
    let store = Arc::new(rig.open_store());
    let rejections = json!([
        { "routeKey": "p/too-slow", "reason": "too_slow", "detail": "recorded" },
        { "routeKey": "p/too-costly", "reason": "too_expensive" },
    ]);
    let score = json!({
        "adequacy": 0.97,
        "selectionCost": 12.5,
        "metrics": { "speed": { "actual": 73.0 } },
    });
    store
        .record_decision(&DecisionInput {
            decision_id: Some("dec-explain-send".into()),
            decision_kind: "single".into(),
            task_id: Some("task-explain".into()),
            parent_session_id: Some("ses-explain".into()),
            send_id: Some("send-explain".into()),
            target_agent: "mason".into(),
            requirements_json: r#"{"iq":80,"eq":20}"#.into(),
            model_chosen_by: Some(striatum_core::route_state_store::ChosenBy::Routing),
            selected_route_key: Some("p/selected".into()),
            selected_provider_id: Some("p".into()),
            selected_model_id: Some("selected".into()),
            score_json: serde_json::to_string(&score).unwrap(),
            rejected_json: serde_json::to_string(&rejections).unwrap(),
            explanation_json: Some(r#"["cost-primary"]"#.into()),
            quota_signal_json: Some(r#"{"state":"present","signals":[]}"#.into()),
            policy_revision: Some("policy-explain".into()),
            anchor_version: ANCHOR_VERSION,
            ..Default::default()
        })
        .unwrap();

    let identity = striatum_core::route_state_store::ProviderOutcome {
        account_ref: "frozen-account".into(),
        credential_id: Some("oauth:p:frozen-account".into()),
        resets_at_ms: None,
        credential_refusal: None,
        ..Default::default()
    };
    store
        .set_decision_provider_identity("dec-explain-send", &identity)
        .unwrap();

    let response = run_route_wire_request(
        &store,
        json!({
            "method": ROUTE_EXPLAIN_OP,
            "params": { "sendID": "send-explain" },
        }),
    )
    .await;
    assert_eq!(response.header.ty, FrameType::Response);
    let body: serde_json::Value = serde_json::from_slice(&response.body).unwrap();
    assert_eq!(body["result"]["decisionID"], "dec-explain-send");
    assert_eq!(body["result"]["providerIdentity"], json!(identity));
    // The ledger's own mark of who named the model isn't part of the answer.
    assert_eq!(
        body["result"]["why"]["requirements"],
        json!({"iq": 80, "eq": 20})
    );
    assert_eq!(body["result"]["why"]["rejections"], rejections);
    assert_eq!(body["result"]["why"]["score"], score);
    assert_eq!(body["result"]["provenance"]["sendID"], "send-explain");
    assert_eq!(body["result"]["provenance"]["taskID"], "task-explain");
    assert_eq!(
        body["result"]["provenance"]["parentSessionID"],
        "ses-explain"
    );
    assert_eq!(body["result"]["provenance"]["targetAgent"], "mason");
}

#[tokio::test]
async fn route_explain_serves_core_fields_from_a_compacted_decision() {
    let rig = Rig::new("route-explain-compacted");
    let store = Arc::new(rig.open_store());
    let candidate = |route: &str| {
        json!({"routeKey": route, "model": route, "elo": 1300.0, "eq": 1200.0,
                "eloSource": "curated", "eqSource": "curated", "eligible": true})
    };
    let mut candidates: Vec<serde_json::Value> = (0..200)
        .map(|index| candidate(&format!("p/other-{index:03}")))
        .collect();
    candidates.extend([candidate("p/selected"), candidate("q/adequate")]);
    let objective = json!({
        "cost": 0.25, "quota": 0.0, "speedScore": 0.5, "selectionCost": 0.25,
        "taskPricing": {"profile": null, "tokens": null, "priceUnit": "mtok_output",
            "listCostUsd": 2.0, "valueMultiplier": 6.0, "valueSource": "operator",
            "pressure": 0.1, "finalCostUsd": 12.0, "normalizedCost": 0.25,
            "omittedDimensions": [], "unpricedDimensions": []},
    });
    let metrics = json!({"elo": {"fact": 1300.0, "target": 1250.0}});
    let score = json!({
        "candidates": candidates,
        "adequacy": 1.0,
        "rawAdequacy": 1.04,
        "selectionCost": 0.25,
        "metrics": metrics,
        "objective": objective,
        "alsoAdequate": ["q/adequate"],
        "pricingMode": "output_only",
    });
    let rejections = json!([{ "routeKey": "p/walled", "reason": "quota_exhausted" }]);
    store
        .record_decision(&DecisionInput {
            decision_id: Some("dec-compacted".into()),
            decision_kind: "single".into(),
            target_agent: "mason".into(),
            requirements_json: r#"{"iq":80,"eq":20}"#.into(),
            selected_route_key: Some("p/selected".into()),
            selected_provider_id: Some("p".into()),
            selected_model_id: Some("selected".into()),
            score_json: serde_json::to_string(&score).unwrap(),
            rejected_json: serde_json::to_string(&rejections).unwrap(),
            explanation_json: Some(r#"["cost-primary"]"#.into()),
            quota_signal_json: Some(
                r#"{"state":"present","signals":[{"capacityKey":"p","pressure":0.1}]}"#.into(),
            ),
            policy_revision: Some("policy-compacted".into()),
            anchor_version: ANCHOR_VERSION,
            ..Default::default()
        })
        .unwrap();
    async fn explain(store: &SharedStore) -> serde_json::Value {
        let response = run_route_wire_request(
            store,
            json!({
                "method": ROUTE_EXPLAIN_OP,
                "params": { "decisionID": "dec-compacted" },
            }),
        )
        .await;
        assert_eq!(response.header.ty, FrameType::Response);
        serde_json::from_slice::<serde_json::Value>(&response.body).unwrap()["result"].clone()
    }
    let full = explain(&store).await;
    assert_eq!(
        full["detailRetention"],
        json!({"detail": "full", "strippedAtMs": null})
    );
    assert_eq!(full["why"]["score"], score);

    // A detail that can't be read is answered in the compact form and says so.
    let set_detail = |detail_z: Option<Vec<u8>>| -> Option<Vec<u8>> {
        store
            .with_writer_for_test(|conn| {
                let was =
                    conn.query_row("SELECT detail_z FROM model_route_decisions", [], |row| {
                        row.get(0)
                    })?;
                conn.execute("UPDATE model_route_decisions SET detail_z = ?1", [detail_z])?;
                Ok(was)
            })
            .unwrap()
    };
    let detail_z = set_detail(Some(b"damaged".to_vec()));
    assert!(detail_z.is_some());
    let damaged = explain(&store).await;
    assert_eq!(
        damaged["detailRetention"],
        json!({"detail": "compact", "strippedAtMs": null})
    );
    assert_eq!(damaged["why"]["score"]["candidatesOmitted"], 200);
    set_detail(detail_z);
    assert_eq!(explain(&store).await, full);

    // The full-detail window has passed and the decision is not sampled.
    let batch = store.strip_decision_detail(i64::MAX, 0, 16, 1_234).unwrap();
    assert_eq!(batch.stripped, 1);
    let compact = explain(&store).await;
    assert_eq!(
        compact["detailRetention"],
        json!({"detail": "compact", "strippedAtMs": 1_234})
    );
    // What core reads: the adequate set and policy revision for its work
    // view, and the selected route's value multiplier for its prices.
    assert_eq!(
        compact.pointer("/why/score/alsoAdequate"),
        Some(&json!(["q/adequate"]))
    );
    assert_eq!(compact["policyRevision"], "policy-compacted");
    assert_eq!(
        compact.pointer("/why/score/objective/taskPricing/valueMultiplier"),
        Some(&json!(6.0))
    );
    assert_eq!(compact["why"]["score"]["objective"], objective);
    assert_eq!(compact["why"]["score"]["metrics"], metrics);
    assert_eq!(
        compact["why"]["score"]["candidates"],
        json!([candidate("p/selected"), candidate("q/adequate")])
    );
    assert_eq!(compact["why"]["score"]["candidatesOmitted"], 200);
    assert_eq!(compact["why"]["rejections"], rejections);
    assert_eq!(compact["why"]["explanation"], json!(["cost-primary"]));
    assert_eq!(
        compact["quotaSignalSnapshot"],
        json!({"state": "present", "signalsOmitted": 1})
    );
    assert_eq!(compact["selectedRoute"]["routeKey"], "p/selected");
}

#[tokio::test]
async fn route_explain_unknown_id_names_key_and_retention() {
    let rig = Rig::new("route-explain-missing");
    let store = Arc::new(rig.open_store());
    let response = run_route_wire_request(
        &store,
        json!({
            "method": ROUTE_EXPLAIN_OP,
            "params": { "decisionID": "dec-pruned" },
        }),
    )
    .await;
    assert_eq!(response.header.ty, FrameType::Error);
    let body: serde_json::Value = serde_json::from_slice(&response.body).unwrap();
    let message = body["message"].as_str().unwrap();
    let retention_days =
        retention::retention_windows(&test_operator_config()).model_route_decisions_days;
    assert_eq!(body["code"], "not_found");
    assert!(message.contains("decisionID 'dec-pruned'"));
    assert!(message.contains(&format!(
        "not found or pruned; retention is {retention_days} days"
    )));
}

#[tokio::test]
async fn route_explain_exactly_one_key_validation_does_not_mutate_decisions() {
    let rig = Rig::new("route-explain-one-key");
    let store = Arc::new(rig.open_store());
    for params in [json!({}), json!({ "decisionID": "dec", "sendID": "send" })] {
        let response = run_route_wire_request(
            &store,
            json!({ "method": ROUTE_EXPLAIN_OP, "params": params }),
        )
        .await;
        assert_eq!(response.header.ty, FrameType::Error);
        let body: serde_json::Value = serde_json::from_slice(&response.body).unwrap();
        assert_eq!(body["code"], "invalid_request");
        assert!(body["message"]
            .as_str()
            .unwrap()
            .contains("exactly one of decisionID or sendID"));
    }
    assert!(store
        .list_decisions(&striatum_store::DecisionListFilter {
            limit: 20,
            ..Default::default()
        })
        .unwrap()
        .is_empty());
}
