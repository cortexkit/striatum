//! Search uses the real dispatcher with module-owned credentials and catalog rows.

use super::conformance_tests::{reserved, Harness, Route};
use serde_json::{json, Value};
use std::sync::Arc;
use striatum_core::RouteStateStore;
use subc_protocol::FrameType;

const CONSUMER: &str = "plexus.web_search";
const NOW: u64 = 1_750_000_000_000;

fn declarations() -> Value {
    json!([{"module_id":"plexus","nonce_verified":true,"role_declarations":{
        "routing/v1":{"consumers":[{"name":CONSUMER,"kind":"search","selectors":["plexus"]}]},
        "search-provider/v1":{"routes":[
            {"provider":"search-fixture","model":"allowance"},
            {"provider":"search-fixture","model":"paid"},
            {"provider":"search-fixture","model":"unpriced"}
        ]}
    }}])
}

fn catalog(allowance_grade: u64) -> Value {
    json!({"catalog_version":1,"resolved_at_ms":NOW,
    "quality_scores":{"graded_by":"operator","graded_at_ms":NOW},"models":{
        "search-fixture/allowance":{"existence":"present","model.type":"search","quality.grade.search":allowance_grade,
                "rate.request.per_request":{"state":"priced","currency":"USD","units":10,"exponent":3,"per":1}},
        "search-fixture/paid":{"existence":"present","model.type":"search","quality.grade.search":400,
                "rate.output.per_result":{"state":"priced","currency":"USD","units":1,"exponent":3,"per":1}},
        "search-fixture/unpriced":{"existence":"present","model.type":"search","quality.grade.search":400}
    }})
}

fn install(h: &Harness, catalog: &Value) {
    let snapshot =
        crate::fusiform_catalog::decode_catalog_get(&serde_json::to_vec(catalog).unwrap()).unwrap();
    h.credentials().lock().unwrap().catalog_snapshot = Some(snapshot);
}

fn setup(grade: u64) -> Arc<Harness> {
    let h = Harness::new("search");
    super::consumers::replace_catalog(&declarations());
    install(&h, &catalog(grade));
    h
}

fn request() -> Value {
    json!({"consumer":CONSUMER,"kind":"search","privacy":"remote_allowed","requirements":{"iq":75},
        "eligible_routes":[{"provider":"search-fixture","model":"allowance"},{"provider":"search-fixture","model":"paid"}],
        "allowance_left":[{"provider":"search-fixture","model":"allowance"}]})
}

async fn selected(route: &Route, params: &Value) -> Value {
    let (ty, value) = route.call("route.select", params).await;
    assert_eq!(ty, FrameType::Response, "{value}");
    let answer: cortexkit_role_routing::select_media::SelectMediaAnswer =
        serde_json::from_value(value["result"].clone()).unwrap();
    let parsed = cortexkit_role_routing::select_search::parse_select_search_request(
        params,
        &super::describe::capabilities(),
        &["search"],
    )
    .unwrap();
    cortexkit_role_routing::select_search::check_answer(&parsed, &answer).unwrap();
    value["result"].clone()
}

async fn refused(route: &Route, params: &Value, code: &str, field: Option<&str>) {
    let (ty, value) = route.call("route.select", params).await;
    assert_eq!(ty, FrameType::Error, "{value}");
    assert_eq!(value["code"], code, "{value}");
    if let Some(field) = field {
        assert_eq!(value["detail"]["field"], field);
    }
}

#[tokio::test]
async fn search_catalog_alias_refreshes_the_join_without_changing_the_catalog() {
    use cortexkit_claustrum_client::{ListedCredential, ScopedCredentialListing};

    let h = Harness::new("search-catalog-alias");
    let mut slots = declarations();
    slots[0]["role_declarations"]["search-provider/v1"]["routes"][0]["provider"] =
        json!("search-platform");
    super::consumers::replace_catalog(&slots);
    install(&h, &catalog(400));
    let route = h.bind(reserved("plexus"), None).await;
    let mut params = request();
    params["eligible_routes"][0]["provider"] = json!("search-platform");
    params["allowance_left"][0]["provider"] = json!("search-platform");
    assert_eq!(selected(&route, &params).await["engine"]["model"], "paid");

    // Search does not use the vault's media-account inventory for admission.
    h.credentials().lock().unwrap().apply_listing(
        &ScopedCredentialListing {
            view: "search-alias".into(),
            credentials: vec![ListedCredential {
                id: "search-key".into(),
                categories: vec!["llm-provider".into()],
                state: "active".into(),
                provider_ids: vec!["search-platform".into()],
                serves: vec!["search-fixture".into()],
                ..Default::default()
            }],
            ..Default::default()
        },
        NOW,
    );
    let answer = selected(&route, &params).await;
    assert_eq!(answer["engine"]["provider"], "search-platform");
    assert_eq!(answer["engine"]["model"], "allowance");
    assert_eq!(
        answer["price"],
        json!({"basis":"metered","rates":{"request.per_request":{"rate":0.01}}})
    );
}

#[tokio::test]
async fn allowance_wins_only_after_the_quality_level_and_keeps_catalog_price() {
    let h = setup(400);
    let route = h.bind(reserved("plexus"), None).await;
    let answer = selected(&route, &request()).await;
    assert_eq!(
        answer["engine"],
        json!({"provider":"search-fixture","model":"allowance","local":false,"caller_local":false,"module":"plexus"})
    );
    assert_eq!(
        answer["price"],
        json!({"basis":"metered","rates":{"request.per_request":{"rate":0.01}}})
    );
    install(&h, &catalog(100));
    let answer = selected(&route, &request()).await;
    assert_eq!(answer["engine"]["model"], "paid");
    assert_eq!(
        answer["price"],
        json!({"basis":"metered","rates":{"output.per_result":{"rate":0.001}}})
    );
    let mut params = request();
    params["requirements"] = json!({});
    assert_eq!(selected(&route, &params).await["engine"]["model"], "paid");
}

/// A search returns several results, and each is paid for.
#[tokio::test]
async fn a_price_per_result_is_compared_for_a_whole_search() {
    let h = setup(400);
    let route = h.bind(reserved("plexus"), None).await;
    let mut params = request();
    params["allowance_left"] = json!([]);
    // One request costs ten thousandths of a dollar, one result this many.
    for (per_result, cheaper) in [(1, "paid"), (2, "allowance"), (9, "allowance")] {
        let mut catalog = catalog(400);
        catalog["models"]["search-fixture/paid"]["rate.output.per_result"]["units"] =
            json!(per_result);
        install(&h, &catalog);
        for iq in [json!({"iq":75}), json!({})] {
            params["requirements"] = iq;
            let answer = selected(&route, &params).await;
            assert_eq!(answer["engine"]["model"], cheaper, "{per_result}: {answer}");
            let rates = if cheaper == "paid" {
                json!({"output.per_result":{"rate":0.001}})
            } else {
                json!({"request.per_request":{"rate":0.01}})
            };
            assert_eq!(answer["price"], json!({"basis":"metered","rates":rates}));
        }
    }
}

#[tokio::test]
async fn unpriced_is_unknown_not_free_and_allowance_does_not_invent_a_quote() {
    let h = setup(400);
    let route = h.bind(reserved("plexus"), None).await;
    let mut params = request();
    params["eligible_routes"][0]["model"] = json!("unpriced");
    params["allowance_left"] = json!([]);
    assert_eq!(selected(&route, &params).await["engine"]["model"], "paid");
    params["allowance_left"] = json!([{"provider":"search-fixture","model":"unpriced"}]);
    let answer = selected(&route, &params).await;
    assert_eq!(answer["engine"]["model"], "unpriced");
    assert!(answer.get("price").is_none());
}

#[tokio::test]
async fn a_search_on_the_persons_own_server_costs_nothing_and_comes_first() {
    let replies: Value = serde_json::from_str(include_str!(
        "../../fixtures/fusiform-search-rows-1224/searxng-free-search.json"
    ))
    .unwrap();
    let mut models = serde_json::Map::new();
    for reply in replies["catalog.get \u{2014} curated search engines"]["response"]
        .as_array()
        .unwrap()
    {
        models.extend(reply["models"].as_object().unwrap().clone());
    }
    let routes: Vec<Value> = models
        .keys()
        .map(|key| key.split_once('/').unwrap())
        .map(|(provider, model)| json!({"provider":provider,"model":model}))
        .collect();
    assert_eq!(routes.len(), 7);
    let mut slots = declarations();
    slots[0]["role_declarations"]["search-provider/v1"]["routes"] = json!(routes);

    let h = Harness::new("search-own-server");
    super::consumers::replace_catalog(&slots);
    let mut catalog = json!({"catalog_version":1,"resolved_at_ms":NOW,"models":models});
    install(&h, &catalog);
    let route = h.bind(reserved("plexus"), None).await;
    let mut params = request();
    params["requirements"] = json!({});
    params["eligible_routes"] = json!(routes);
    let own_server = json!({"provider":"searxng","model":"search"});
    for allowance_left in [json!([]), json!([own_server])] {
        params["allowance_left"] = allowance_left;
        let answer = selected(&route, &params).await;
        assert_eq!(answer["engine"]["provider"], "searxng", "{answer}");
        assert_eq!(
            answer["price"],
            json!({"basis":"metered","rates":{"request.per_request":{"rate":0.0}}})
        );
    }

    // Without its unit the zero says nothing about one search, and the cheapest
    // priced engine comes first.
    let rate = &mut catalog["models"]["searxng/search"]["rate.request.per_request"];
    rate.as_object_mut().unwrap().remove("per").unwrap();
    install(&h, &catalog);
    params["allowance_left"] = json!([]);
    let answer = selected(&route, &params).await;
    assert_eq!(answer["engine"]["provider"], "deepseek", "{answer}");
}

#[tokio::test]
async fn search_policy_and_eligible_subset_are_hard_filters() {
    let h = setup(400);
    let route = h.bind(reserved("plexus"), None).await;
    for policy in [json!({"not_for":[CONSUMER]}), json!({"pin_only":true})] {
        h.edit_config(|config| config["models"]["search-fixture/allowance"] = policy);
        assert_eq!(
            selected(&route, &request()).await["engine"]["model"],
            "paid"
        );
    }
    h.edit_config(|config| config["models"]["search-fixture/allowance"] = json!({}));
    let mut params = request();
    params["exclude"] = json!(["search-fixture/allowance"]);
    assert_eq!(selected(&route, &params).await["engine"]["model"], "paid");
    params["exclude"] = json!(["search-fixture/allowance:fast"]);
    refused(&route, &params, "invalid_request", Some("exclude")).await;
    params["exclude"] = json!(["search-fixture/unknown:fast"]);
    selected(&route, &params).await;
    params["eligible_routes"] = json!([]);
    params["allowance_left"] = json!([]);
    refused(&route, &params, "no_route", None).await;
    params["allowance_left"] = json!([{"provider":"search-fixture","model":"allowance"}]);
    refused(
        &route,
        &params,
        "invalid_request",
        Some("allowance_left[0]"),
    )
    .await;
}

#[tokio::test]
async fn search_requirement_guard_refuses_every_unknown_member_by_name() {
    let h = setup(400);
    let route = h.bind(reserved("plexus"), None).await;
    for field in ["format", "tools", "context_tokens", "future_requirement"] {
        let mut params = request();
        params["requirements"] = json!({field:null});
        refused(&route, &params, "invalid_requirements", Some(field)).await;
    }
    for iq in [json!(101), json!(-1), json!(1.5), json!("50")] {
        let mut params = request();
        params["requirements"] = json!({"iq":iq});
        refused(&route, &params, "invalid_requirements", Some("iq")).await;
    }
}

#[tokio::test]
async fn search_privacy_guard_requires_explicit_remote_permission_and_refuses_caller_local() {
    let h = setup(400);
    let route = h.bind(reserved("plexus"), None).await;
    let mut params = request();
    params.as_object_mut().unwrap().remove("privacy");
    refused(&route, &params, "invalid_request", Some("privacy")).await;
    params["privacy"] = json!("local_only");
    refused(&route, &params, "no_route", None).await;
    params["privacy"] = json!("remote_allowed");
    params["caller_local"] = json!(null);
    refused(&route, &params, "invalid_request", Some("caller_local")).await;
}

#[tokio::test]
async fn search_allowance_guard_requires_subset_and_refuses_other_kinds() {
    let h = setup(400);
    let route = h.bind(reserved("plexus"), None).await;
    let mut params = request();
    params.as_object_mut().unwrap().remove("eligible_routes");
    refused(
        &route,
        &params,
        "invalid_request",
        Some("allowance_left[0]"),
    )
    .await;
    params = request();
    params["allowance_left"][0]["model"] = json!("outside");
    refused(
        &route,
        &params,
        "invalid_request",
        Some("allowance_left[0]"),
    )
    .await;
    for kind in ["llm", "transcribe", "image"] {
        params = request();
        params["consumer"] = json!("plexus.other");
        params["kind"] = json!(kind);
        params["requirements"] = json!({"iq":0});
        params["allowance_left"] = json!([]);
        if kind == "llm" {
            params.as_object_mut().unwrap().remove("privacy");
        }
        refused(&route, &params, "invalid_request", Some("allowance_left")).await;
    }
}

#[tokio::test]
async fn omitted_kind_uses_declared_search_and_otherwise_keeps_chat_decoding() {
    let h = setup(400);
    let route = h.bind(reserved("plexus"), None).await;
    let mut params = request();
    params.as_object_mut().unwrap().remove("kind");
    let (ty, reply) = route.call("route.select", &params).await;
    assert_eq!(ty, FrameType::Response, "{reply}");
    assert_eq!(reply["result"]["engine"]["model"], "allowance");
    params.as_object_mut().unwrap().remove("privacy");
    refused(&route, &params, "invalid_request", Some("privacy")).await;
    let mut entries = declarations();
    entries[0]["role_declarations"]["routing/v1"]["consumers"]
        .as_array_mut()
        .unwrap()
        .push(json!({"name":"plexus.chat","kind":"llm"}));
    super::consumers::replace_catalog(&entries);
    for consumer in ["plexus.chat", "undeclared.chat"] {
        // The chat parser still requires iq. Search would instead require privacy.
        refused(
            &route,
            &json!({"consumer":consumer,"requirements":{}}),
            "invalid_requirements",
            Some("iq"),
        )
        .await;
    }
}

#[tokio::test]
async fn search_declarations_are_atomic_verified_and_join_only_catalog_search_rows() {
    let h = setup(400);
    let route = h.bind(reserved("plexus"), None).await;
    let mut entries = declarations();
    let good = entries[0]["role_declarations"]["search-provider/v1"]["routes"][0].clone();
    entries[0]["role_declarations"]["search-provider/v1"]["routes"] = json!([good.clone(), good]);
    super::consumers::replace_catalog(&entries);
    refused(&route, &request(), "no_route", None).await;
    assert!(super::consumers::health()
        .to_string()
        .contains("duplicate_route"));
    entries = declarations();
    entries[0]["role_declarations"]["search-provider/v1"]["routes"]
        .as_array_mut()
        .unwrap()
        .push(json!({"provider":"bad","model":"","account":"hidden"}));
    super::consumers::replace_catalog(&entries);
    refused(&route, &request(), "no_route", None).await;
    assert!(super::consumers::health()
        .to_string()
        .contains("invalid_declaration"));
    entries = declarations();
    entries[0]["nonce_verified"] = json!(false);
    // A separate verified entry declares the consumer, so its ownership does
    // not rely on the unverified search-provider declaration.
    entries.as_array_mut().unwrap().push(json!({"module_id":"plexus","nonce_verified":true,"role_declarations":{"routing/v1":{"consumers":[{"name":CONSUMER}]}}}));
    super::consumers::replace_catalog(&entries);
    refused(&route, &request(), "no_route", None).await;
    assert!(super::consumers::health()
        .to_string()
        .contains("unverified"));
    super::consumers::replace_catalog(&declarations());
    let mut missing = catalog(400);
    missing["models"]
        .as_object_mut()
        .unwrap()
        .remove("search-fixture/allowance");
    missing["models"]["search-fixture/paid"]["model.type"] = json!("speech");
    install(&h, &missing);
    refused(&route, &request(), "no_route", None).await;
    let health = super::consumers::health().to_string();
    assert!(health.contains("search-fixture/allowance excluded: missing catalog search row"));
    assert!(health.contains("search-fixture/paid excluded: missing catalog search row"));
}

#[tokio::test]
async fn search_report_outcomes_are_route_scoped_bounded_and_idempotent() {
    let _clock = crate::InjectedClock::set(NOW);
    let _replay = striatum_store::replay::Inputs::new(NOW as i64).install();
    for (status, legacy, wait, cooldown, success) in [
        ("served", "completed", None, None, true),
        ("served_empty", "completed", None, None, true),
        ("throttled", "failed", Some(1234), Some(1234), false),
        (
            "throttled",
            "failed",
            Some(7_200_000),
            Some(3_600_000),
            false,
        ),
        ("throttled", "failed", None, Some(5_000), false),
        ("quota", "failed", None, Some(3_600_000), false),
        ("credential", "failed", None, Some(3_600_000), false),
        ("unavailable", "failed", None, Some(5_000), false),
        ("rejected", "cancelled", None, None, false),
    ] {
        let h = setup(400);
        let route = h.bind(reserved("plexus"), None).await;
        let answer = selected(&route, &request()).await;
        let mut report = json!({"decision_id":answer["decision_id"],"outcome":legacy,"attempt_outcome":{"status":status}});
        if let Some(wait) = wait {
            report["attempt_outcome"]["retry_after_ms"] = json!(wait);
        }
        let (ty, reply) = route.call("route.report", &report).await;
        assert_eq!(ty, FrameType::Response, "{status}: {reply}");
        let key = "search-fixture/allowance";
        let snapshot = h.store().build_snapshot(NOW as f64).unwrap();
        let state = snapshot.route_state(striatum_core::RouteId::with_capacity(
            striatum_core::CapacityId::from_legacy_key(key).unwrap(),
            None,
        ));
        assert_eq!(
            state.and_then(|state| state.cooldown_until),
            cooldown.map(|wait| (NOW + wait) as f64),
            "{status}"
        );
        assert_eq!(
            state.and_then(|state| state.success_ema),
            success.then_some(1.0),
            "{status}"
        );
        assert!(
            snapshot
                .by_route
                .get(&striatum_core::RouteId::from_parts(
                    "search-fixture".to_owned(),
                    "paid".to_owned(),
                    None
                ))
                .is_none(),
            "{status}: sibling route was affected"
        );
        let duplicate = route.call("route.report", &report).await;
        assert_eq!(duplicate, (ty, reply));
        assert_eq!(
            h.store()
                .build_snapshot(NOW as f64)
                .unwrap()
                .route_state(striatum_core::RouteId::with_capacity(
                    striatum_core::CapacityId::from_legacy_key(key).unwrap(),
                    None
                ))
                .and_then(|state| state.cooldown_until),
            state.and_then(|state| state.cooldown_until)
        );
        if let Some(cooldown_wait) = cooldown {
            assert_eq!(
                selected(&route, &request()).await["engine"]["model"],
                "paid",
                "{status}"
            );
            h.credentials().lock().unwrap().engine_clock_offset_ms = cooldown_wait + 1;
            assert_eq!(
                selected(&route, &request()).await["engine"]["model"],
                "allowance",
                "{status}: next select is the recovery test"
            );
        } else {
            assert_eq!(
                selected(&route, &request()).await["engine"]["model"],
                "allowance",
                "{status}"
            );
        }
        if status == "throttled" && wait.is_some() {
            assert!(!snapshot.unresolved_routes.contains_key(key));
            let wall_class: Option<String> = rusqlite::Connection::open(h.store_path())
                .unwrap()
                .query_row(
                    "SELECT wall_class FROM block WHERE kind='route' AND origin_key=json_array('search-fixture','allowance',NULL)",
                    [],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(
                wall_class.as_deref(),
                Some("transient"),
                "an explicit provider retry must be distinguishable from a guessed or outage cooldown"
            );
        }
    }
}

#[tokio::test]
async fn unmarked_attempt_cooldowns_do_not_inherit_an_explicit_rate_limit_marker() {
    let _clock = crate::InjectedClock::set(NOW);
    let _replay = striatum_store::replay::Inputs::new(NOW as i64).install();
    let h = setup(400);
    let route = h.bind(reserved("plexus"), None).await;
    let mut decisions = Vec::new();
    for _ in 0..3 {
        let answer = selected(&route, &request()).await;
        decisions.push(answer["decision_id"].as_str().unwrap().to_owned());
    }
    for ((index, status, retry), decision_id) in [
        ("explicit", "throttled", Some(5_000)),
        ("default", "throttled", None),
        ("outage", "unavailable", None),
    ]
    .into_iter()
    .zip(decisions)
    {
        let mut report = json!({"decision_id":decision_id,"outcome":"failed",
            "attempt_outcome":{"status":status}});
        if let Some(retry) = retry {
            report["attempt_outcome"]["retry_after_ms"] = json!(retry);
        }
        let (ty, reply) = route.call("route.report", &report).await;
        assert_eq!(ty, FrameType::Response, "{index}: {reply}");
        let (wall_class, has_spelling): (Option<String>,bool) = rusqlite::Connection::open(h.store_path())
            .unwrap()
            .query_row(
                "SELECT wall_class, EXISTS(SELECT 1 FROM model_route_state WHERE identity_key=json_array('search-fixture/allowance'))
                 FROM block WHERE kind='route' AND origin_key=json_array('search-fixture','allowance',NULL)",
                [],
                |row| Ok((row.get(0)?,row.get(1)?)),
            )
            .unwrap();
        assert!(!has_spelling);
        assert_eq!(
            wall_class.as_deref(),
            (index == "explicit").then_some("transient"),
            "{index}: each new pause must carry its own evidence class"
        );
    }
}

#[tokio::test]
async fn serving_bytes_match_search_vectors() {
    use sha2::{Digest, Sha256};
    use std::collections::{BTreeMap, BTreeSet};
    let _clock = crate::InjectedClock::set(NOW);
    let _ids = striatum_store::replay::Inputs::new(NOW as i64).install();
    let h = setup(400);
    let route = h.bind(reserved("plexus"), None).await;
    let mut samples = BTreeMap::new();
    for (name, grade, params, model, error) in [
        ("01-allowance-wins", 400, request(), Some("allowance"), None),
        ("02-paid-clears-level", 100, request(), Some("paid"), None),
        (
            "03-empty-subset",
            400,
            {
                let mut params = request();
                params["eligible_routes"] = json!([]);
                params["allowance_left"] = json!([]);
                params
            },
            None,
            Some("no_route"),
        ),
        (
            "04-refused-requirement",
            400,
            {
                let mut params = request();
                params["requirements"]["format"] = json!("text/plain");
                params
            },
            None,
            Some("invalid_requirements"),
        ),
    ] {
        install(&h, &catalog(grade));
        let frame = route.request_frame("route.select", &params);
        let request = frame.body.clone();
        let reply = h.handle(frame).await;
        let value: Value = serde_json::from_slice(&reply.body).unwrap();
        if let Some(model) = model {
            assert_eq!(reply.header.ty, FrameType::Response, "{name}: {value}");
            assert_eq!(value["result"]["engine"]["model"], model);
            assert_eq!(value["result"]["expires_at_ms"], NOW + 600_000);
            let answer = serde_json::from_value(value["result"].clone()).unwrap();
            let parsed = cortexkit_role_routing::select_search::parse_select_search_request(
                &params,
                &super::describe::capabilities(),
                &["search"],
            )
            .unwrap();
            cortexkit_role_routing::select_search::check_answer(&parsed, &answer).unwrap();
            assert_eq!(serde_json::to_value(answer).unwrap(), value["result"]);
        } else {
            assert_eq!(reply.header.ty, FrameType::Error);
            assert_eq!(value["code"], error.unwrap());
            if name == "04-refused-requirement" {
                assert_eq!(value["detail"]["field"], "format");
            }
        }
        // Preserve dispatcher bytes, including member order and refusal detail.
        let mut pair = b"{\"request\":".to_vec();
        pair.extend_from_slice(&request);
        pair.extend_from_slice(b",\"reply\":");
        pair.extend_from_slice(&reply.body);
        pair.push(b'}');
        samples.insert(format!("{name}.json"), pair);
    }
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/route-select-search-v1");
    let update = std::env::var_os("UPDATE_ROUTE_SELECT_SEARCH_VECTORS").is_some();
    let mut sums = String::new();
    for (name, bytes) in &samples {
        let path = dir.join(name);
        if update {
            std::fs::create_dir_all(&dir).unwrap();
            std::fs::write(&path, bytes).unwrap();
        }
        assert_eq!(std::fs::read(&path).expect(name), *bytes, "{name}");
        sums.push_str(&format!("{:x}  {name}\n", Sha256::digest(bytes)));
    }
    if update {
        std::fs::write(dir.join("SHA256SUMS"), &sums).unwrap();
    }
    assert_eq!(
        std::fs::read_to_string(dir.join("SHA256SUMS")).unwrap(),
        sums
    );
    let files: BTreeSet<_> = std::fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    assert_eq!(
        files,
        samples
            .keys()
            .cloned()
            .chain(["README.md".into(), "SHA256SUMS".into()])
            .collect()
    );
}
