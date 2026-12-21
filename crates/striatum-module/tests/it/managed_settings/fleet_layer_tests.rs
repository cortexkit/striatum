use super::*;

const THRESHOLD: &str = "/consecutive_terminal_failure_threshold";
const EXPONENT: &str = "/demand_exponent";

fn snapshot(rig: &Rig, layer: ConfigLayer, document: &str) -> ConfigLayerSnapshot {
    let has_file = layer == ConfigLayer::User;
    let mut snapshot = ConfigLayerSnapshot::file(
        "striatum",
        layer,
        rig.config.to_str().unwrap(),
        Some(document.as_bytes().to_vec()),
    );
    if !has_file {
        snapshot.path = None;
    }
    snapshot
}

async fn declared(rig: &mut Rig) -> Frame {
    let declaration = rig.declare().await;
    rig.send(
        FrameType::Response,
        declaration.header.corr,
        vector!("config_declare_reply"),
    )
    .await;
    rig.request("config.get").await
}

async fn review_reply(rig: &mut Rig, request: Value) -> Value {
    rig.send(FrameType::Request, 83, request).await;
    let frame = rig
        .receive(DEADLINE, "module did not reply to config.review")
        .await;
    assert_eq!(
        (frame.header.ty, frame.header.channel, frame.header.corr),
        (FrameType::Response, 0, 83)
    );
    let reply = body(&frame);
    assert_eq!(reply["op"], "config.review");
    reply
}

#[tokio::test]
async fn fleet_review_reports_values_and_sources_at_their_actual_rank() {
    let mut rig = Rig::start(true, "{}").await;
    let get = declared(&mut rig).await;
    let fleet = snapshot(
        &rig,
        ConfigLayer::Fleet,
        r#"{"consecutive_terminal_failure_threshold":12,"demand_exponent":2}"#,
    );
    let empty_user = snapshot(&rig, ConfigLayer::User, "{}");
    let active = json!({
        "effective": {"consecutive_terminal_failure_threshold":12,"demand_exponent":2},
        "generation": 2,
        "layers": [fleet, empty_user],
        "sources": {THRESHOLD:"fleet", EXPONENT:"fleet"},
        "status": "active"
    });
    rig.send(
        FrameType::Response,
        get.header.corr,
        json!({"op":"config.get","active":active}),
    )
    .await;
    let candidate = snapshot(
        &rig,
        ConfigLayer::Fleet,
        r#"{"consecutive_terminal_failure_threshold":12,"demand_exponent":3}"#,
    );
    let user = snapshot(
        &rig,
        ConfigLayer::User,
        "{\n  \"consecutive_terminal_failure_threshold\": 4\n}",
    );
    let mut base = active;
    base["status"] = json!("unstamped");
    let reply = review_reply(
        &mut rig,
        json!({
            "op": "config.review", "base": base, "base_generation": 2,
            "layers": [candidate, user]
        }),
    )
    .await;
    assert_eq!(reply["refusals"], json!([]));
    for (path, old, new, source) in [(THRESHOLD, 12, 4, "user"), (EXPONENT, 2, 3, "fleet")] {
        let change = reply["fields"]
            .as_array()
            .unwrap()
            .iter()
            .find(|change| change["path"] == path)
            .expect("missing field change");
        assert_eq!(change["old_source"], "fleet");
        assert_eq!(change["new_source"], source);
        assert_eq!(change["old"]["value"].as_f64(), Some(f64::from(old)));
        assert_eq!(change["new"]["value"].as_f64(), Some(f64::from(new)));
        assert_eq!(change["apply"], "live");
    }
    rig.finish().await;
}

#[tokio::test]
async fn fleet_review_checks_the_original_json_bytes() {
    let mut rig = Rig::start(true, "{}").await;
    let _get = declared(&mut rig).await;
    for (document, reason) in [
        (
            r#"{"accounts":{"paid_credits":false,"paid_credits":true}}"#,
            "duplicate field `paid_credits`",
        ),
        (r#"{"demand_exponent":}"#, "expected value"),
    ] {
        let fleet = snapshot(&rig, ConfigLayer::Fleet, document);
        let reply = review_reply(
            &mut rig,
            json!({
                "op":"config.review", "base":null, "base_generation":0, "layers":[fleet]
            }),
        )
        .await;
        assert_eq!(reply["fields"], json!([]));
        assert_eq!(reply["refusals"][0]["code"], "value_invalid");
        assert!(
            reply["refusals"][0]["reasons"][0]
                .as_str()
                .unwrap()
                .contains(reason),
            "{reply}"
        );
    }
    rig.finish().await;
}

#[tokio::test]
async fn unknown_snapshot_does_not_change_the_effective_document_applied() {
    let mut rig = Rig::start(true, "{}").await;
    let get = declared(&mut rig).await;
    let future = snapshot(&rig, ConfigLayer::Unknown("future-layer".into()), "{}");
    let user = snapshot(&rig, ConfigLayer::User, "{}");
    // Neither snapshot supplies the effective retention; taking the delivered
    // document rather than re-merging the known snapshots is observable.
    rig.send(
        FrameType::Response,
        get.header.corr,
        json!({
            "op":"config.get",
            "pending": {
                "generation":4, "attempt":8, "status":"pending", "layers":[future,user],
                "effective":{"retention":{"model_route_decisions_days":37}}, "sources":{}
            }
        }),
    )
    .await;
    let report = rig.request("config.applied").await;
    assert_eq!(body(&report), vector!("config_applied_request_ack"));
    rig.send(
        FrameType::Response,
        report.header.corr,
        vector!("config_applied_reply"),
    )
    .await;
    rig.bind().await;
    assert_serves_approved_view(&mut rig).await;
    rig.finish().await;
}

#[tokio::test]
async fn review_refuses_to_approve_an_unknown_layer() {
    let mut rig = Rig::start(true, "{}").await;
    let _get = declared(&mut rig).await;
    let future = snapshot(&rig, ConfigLayer::Unknown("future-layer".into()), "{}");
    let user = snapshot(&rig, ConfigLayer::User, "{}");
    let reply = review_reply(
        &mut rig,
        json!({
            "op":"config.review", "base":null, "base_generation":0, "layers":[future,user]
        }),
    )
    .await;
    assert_eq!(reply["fields"], json!([]));
    assert_eq!(reply["refusals"][0]["code"], "layer_forbidden");
    assert_eq!(
        reply["refusals"][0]["reasons"],
        json!(["routing is too old to review settings layer \"future-layer\""])
    );
    rig.finish().await;
}
