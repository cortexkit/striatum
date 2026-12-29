use super::{DecodeError, Request};
use serde_json::{json, Value};
use striatum_core::personal_models::{ApprovedOrders, ModelChoice, SummaryChoice};

fn name<'a>(provider: &'a str, model: &'a str, effort: Option<&'a str>) -> ModelChoice<'a> {
    ModelChoice {
        provider,
        model,
        effort,
    }
}

fn reply(
    request: &Value,
    profile: &ApprovedOrders<'_>,
    project: Option<&ApprovedOrders<'_>>,
) -> Value {
    let request = Request::decode(request).expect("valid personal inventory");
    serde_json::to_value(request.select(profile, project)).unwrap()
}

fn no_choice(code: &str, retryable: bool) -> Value {
    json!({"none": {"code": code, "retryable": retryable}})
}

fn opencode_summary() -> Value {
    json!({
        "task": "magic-context.summary",
        "app_models": {
            "format": 1,
            "app": {"profile": "Desk+Lab", "harness": "opencode2", "version": "1.2.3"},
            "read_at_ms": 123456,
            "complete": true,
            "default_model": {"provider": "north", "model": "wide"},
            "sign_ins": [
                {"id": "North@Desk", "provider": "north", "names": "credential", "kind": "oauth", "address": "internet"},
                {"id": "south:desk", "provider": "south", "names": "environment", "kind": "key", "address": "internet"},
                {"id": "near:desk", "provider": "near", "names": "provider", "kind": "none", "address": "loopback"}
            ],
            "models": [
                {"provider": "north", "model": "wide", "sign_in": "North@Desk", "context": 31000, "output": 7100, "efforts": ["low", "high"], "input": 23900},
                {"provider": "north", "model": "brief", "sign_in": "North@Desk", "context": 10000, "output": 2000, "efforts": []},
                {"provider": "south", "model": "lab/flat", "sign_in": "south:desk", "context": 5000, "output": 900, "efforts": [],
                 "price_per_million": {"input": 0.1, "output": 0.8, "cache_read": 0.01}},
                {"provider": "near", "model": "local", "sign_in": "near:desk", "context": 4000, "output": 600, "efforts": [],
                 "price_per_million": {"input": 0, "output": 0}}
            ]
        },
        "tried": [],
        "chat_model": {"provider": "north", "model": "wide", "sign_in": "North@Desk", "effort": "high"}
    })
}

fn pi_nightly() -> Value {
    json!({
        "task": "magic-context.dream",
        "app_models": {
            "format": 1,
            "app": {"profile": "field-notes", "harness": "pi", "version": "1.0.0"},
            "read_at_ms": 123457,
            "complete": true,
            "default_model": {"provider": "east-services", "model": "deep"},
            "sign_ins": [
                {"id": "notebook:east", "provider": "east-services", "names": "provider", "kind": "oauth", "address": "internet"},
                {"id": "notebook:west", "provider": "west", "names": "provider", "kind": "external", "address": "private"}
            ],
            "models": [
                {"provider": "east-services", "model": "deep", "sign_in": "notebook:east", "context": 73000, "output": 18000,
                 "efforts": ["minimal", "high"]},
                {"provider": "west", "model": "quick", "sign_in": "notebook:west", "context": 10000, "output": 1500, "efforts": []}
            ]
        },
        "tried": []
    })
}

#[test]
fn opencode_summary_uses_the_chat_effort_and_inventory_limits() {
    let wire = opencode_summary();
    let request = Request::decode(&wire).unwrap();
    assert_eq!(request.profile(), "Desk+Lab");
    assert_eq!(request.harness(), "opencode2");
    assert_eq!(
        reply(&wire, &ApprovedOrders::default(), None),
        json!({"choice": {"provider": "north", "model": "wide", "effort": "high", "sign_in": "North@Desk",
                          "context": 31000, "output": 7100, "source": "chat"}})
    );

    let profile = ApprovedOrders {
        summary: Some(&[SummaryChoice::ChatModel]),
        ..Default::default()
    };
    let order = [SummaryChoice::Model(name("north", "brief", None))];
    let project = ApprovedOrders {
        summary: Some(&order),
        ..Default::default()
    };
    assert_eq!(
        reply(&wire, &profile, Some(&project)),
        json!({"choice": {"provider": "north", "model": "brief", "sign_in": "North@Desk",
                          "context": 10000, "output": 2000, "source": "configured"}})
    );
}

#[test]
fn opencode_nightly_cost_stays_unknown_even_with_a_zero_price_and_loopback() {
    let mut wire = opencode_summary();
    wire["task"] = json!("magic-context.dream");
    wire.as_object_mut().unwrap().remove("chat_model");
    assert_eq!(
        reply(&wire, &ApprovedOrders::default(), None),
        no_choice("cost_unknown", false)
    );
}

#[test]
fn pi_nightly_uses_the_approved_order_and_dotted_project_override() {
    let mut wire = pi_nightly();
    let dream = [name("east-services", "deep", Some("high"))];
    let profile = ApprovedOrders {
        dream: Some(&dream),
        ..Default::default()
    };
    assert_eq!(
        reply(&wire, &profile, None),
        json!({"choice": {"provider": "east-services", "model": "deep", "sign_in": "notebook:east",
                          "context": 73000, "output": 18000, "effort": "high", "source": "configured"}})
    );

    wire["task"] = json!("magic-context.dream.notes.weekly");
    let order = [name("west", "quick", None)];
    let project = ApprovedOrders {
        nightly_tasks: [("magic-context.dream.notes.weekly", order.as_slice())].into(),
        ..Default::default()
    };
    assert_eq!(
        reply(&wire, &profile, Some(&project)),
        json!({"choice": {"provider": "west", "model": "quick", "sign_in": "notebook:west",
                          "context": 10000, "output": 1500, "source": "configured"}})
    );
}

#[test]
fn pi_nightly_second_try_skips_only_the_exact_identity() {
    let mut wire = pi_nightly();
    wire["tried"] = json!([
        {"provider": "east-services", "model": "deep", "effort": "high", "sign_in": "notebook:east"},
        {"provider": "east-services", "model": "deep", "effort": "minimal", "sign_in": "notebook:EAST"}
    ]);
    let order = [
        name("east-services", "deep", Some("high")),
        name("east-services", "deep", Some("unlisted")),
        name("east-services", "deep", Some("minimal")),
    ];
    let profile = ApprovedOrders {
        dream: Some(&order),
        ..Default::default()
    };
    assert_eq!(
        reply(&wire, &profile, None),
        json!({"choice": {"provider": "east-services", "model": "deep", "sign_in": "notebook:east",
                          "context": 73000, "output": 18000, "effort": "minimal", "source": "configured"}})
    );

    let profile = ApprovedOrders {
        dream: Some(&order[..2]),
        ..Default::default()
    };
    assert_eq!(reply(&wire, &profile, None), no_choice("tried_out", false));
}

#[test]
fn opencode_incomplete_list_waits_for_an_earlier_configured_model() {
    let mut wire = opencode_summary();
    wire["app_models"]["complete"] = json!(false);
    for member in ["sign_ins", "models"] {
        wire["app_models"][member]
            .as_array_mut()
            .unwrap()
            .truncate(1);
    }
    wire["chat_model"].as_object_mut().unwrap().remove("effort");
    let order = [
        SummaryChoice::Model(name("north", "brief", None)),
        SummaryChoice::ChatModel,
    ];
    let profile = ApprovedOrders {
        summary: Some(&order),
        ..Default::default()
    };
    assert_eq!(
        reply(&wire, &profile, None),
        no_choice("inventory_incomplete", true)
    );

    wire["app_models"]["complete"] = json!(true);
    assert_eq!(
        reply(&wire, &profile, None),
        json!({"choice": {"provider": "north", "model": "wide", "sign_in": "North@Desk",
                          "context": 31000, "output": 7100, "source": "configured"}})
    );
}

#[test]
fn missing_or_zero_limits_do_not_make_a_known_model_retryable() {
    for member in ["context", "output"] {
        let mut wire = opencode_summary();
        wire["app_models"]["complete"] = json!(false);
        wire["app_models"]["models"][0]
            .as_object_mut()
            .unwrap()
            .remove(member);
        assert_eq!(
            reply(&wire, &ApprovedOrders::default(), None),
            no_choice("not_runnable", false)
        );

        wire["app_models"]["models"][0][member] = json!(0);
        assert_eq!(
            reply(&wire, &ApprovedOrders::default(), None),
            no_choice("not_runnable", false)
        );
    }
}

#[test]
fn a_missing_chat_binding_never_falls_back_to_the_default_or_current_sign_in() {
    let profile = ApprovedOrders::default();
    let mut wire = opencode_summary();
    wire["chat_model"]["sign_in"] = json!("retired:north");
    assert_eq!(
        reply(&wire, &profile, None),
        no_choice("not_runnable", false)
    );
    wire["app_models"]["complete"] = json!(false);
    assert_eq!(
        reply(&wire, &profile, None),
        no_choice("inventory_incomplete", true)
    );

    wire["chat_model"]["model"] = json!("retired-model");
    wire["app_models"]["default_model"]["model"] = json!("also-retired");
    wire["app_models"]["complete"] = json!(true);
    assert_eq!(
        reply(&wire, &profile, None),
        no_choice("not_runnable", false)
    );

    wire["app_models"]["default_model"]["model"] = json!("wide");
    wire.as_object_mut().unwrap().remove("chat_model");
    assert_eq!(
        reply(&wire, &profile, None),
        no_choice("not_runnable", false)
    );
}

#[test]
fn rejects_unknown_or_cross_provider_sign_ins_in_inventory() {
    for wrong_sign_in in ["not-listed", "south:desk"] {
        let mut wire = opencode_summary();
        wire["app_models"]["complete"] = json!(false);
        wire["app_models"]["models"][0]["sign_in"] = json!(wrong_sign_in);
        assert_eq!(
            Request::decode(&wire).err(),
            Some(DecodeError::InvalidBinding)
        );
    }
    let mut wire = opencode_summary();
    wire["chat_model"]["sign_in"] = json!("south:desk");
    assert_eq!(
        Request::decode(&wire).err(),
        Some(DecodeError::InvalidBinding)
    );

    wire["chat_model"]["sign_in"] = json!("North@Desk");
    wire["tried"] =
        json!([{"provider": "north", "model": "retired-model", "sign_in": "south:desk"}]);
    assert_eq!(
        Request::decode(&wire).err(),
        Some(DecodeError::InvalidBinding)
    );
    wire["tried"][0]["sign_in"] = json!("retired:north");
    assert!(Request::decode(&wire).is_ok());
}

#[test]
fn rejects_duplicate_sign_in_ids_active_providers_and_model_names() {
    let mut wire = opencode_summary();
    wire["app_models"]["sign_ins"][1]["id"] = json!("North@Desk");
    assert_eq!(
        Request::decode(&wire).err(),
        Some(DecodeError::DuplicateSignInId)
    );

    wire["app_models"]["sign_ins"][1]["id"] = json!("another:north");
    wire["app_models"]["sign_ins"][1]["provider"] = json!("north");
    assert_eq!(
        Request::decode(&wire).err(),
        Some(DecodeError::DuplicateProviderSignIn)
    );

    let mut wire = opencode_summary();
    wire["app_models"]["models"][1]["model"] = json!("wide");
    assert_eq!(
        Request::decode(&wire).err(),
        Some(DecodeError::DuplicateModel)
    );
}

#[test]
fn opaque_ids_must_not_be_empty_or_contain_whitespace_or_controls() {
    for id in ["", "space inside", "a\u{2003}b", "line\nbreak", "\u{0000}"] {
        let mut wire = opencode_summary();
        wire["app_models"]["app"]["profile"] = json!(id);
        assert_eq!(
            Request::decode(&wire).err(),
            Some(DecodeError::InvalidProfileId)
        );

        wire["app_models"]["app"]["profile"] = json!("Desk+Lab");
        wire["app_models"]["sign_ins"][0]["id"] = json!(id);
        assert_eq!(
            Request::decode(&wire).err(),
            Some(DecodeError::InvalidSignInId)
        );
    }
}

#[test]
fn rejects_extra_or_credential_members_and_non_object_records() {
    for (parent, key) in [
        ("", "scope"),
        ("/app_models", "provider_headers"),
        ("/app_models/app", "credential"),
        ("/app_models/default_model", "sign_in"),
        ("/app_models/sign_ins/0", "access_token"),
        ("/app_models/models/0", "api_key"),
        ("/app_models/models/2/price_per_million", "guaranteed_free"),
        ("/chat_model", "token"),
    ] {
        let mut wire = opencode_summary();
        wire.pointer_mut(parent).unwrap()[key] = json!("unexpected");
        assert_eq!(
            Request::decode(&wire).err(),
            Some(DecodeError::InvalidShape),
            "{parent}/{key}"
        );
    }

    let mut wire = opencode_summary();
    wire["tried"] = json!([{"provider": "north", "model": "wide", "sign_in": "North@Desk", "key": "unexpected"}]);
    assert_eq!(
        Request::decode(&wire).err(),
        Some(DecodeError::InvalidShape)
    );

    let mut wire = opencode_summary();
    wire["app_models"]["sign_ins"][0]["names"] = json!({"credential": null});
    assert_eq!(
        Request::decode(&wire).err(),
        Some(DecodeError::InvalidShape)
    );

    let mut wire = opencode_summary();
    wire["app_models"]["app"] = json!(["Desk+Lab", "opencode2", "1.2.3"]);
    assert_eq!(
        Request::decode(&wire).err(),
        Some(DecodeError::InvalidShape)
    );
}

#[test]
fn rejects_other_formats_tasks_and_nightly_chat_models() {
    let mut wire = opencode_summary();
    wire["app_models"]["format"] = json!(2);
    assert_eq!(
        Request::decode(&wire).err(),
        Some(DecodeError::UnsupportedFormat)
    );

    wire["app_models"]["format"] = json!(1);
    for task in [
        "summary",
        "magic-context.summary.extra",
        "magic-context.dreamer",
        "magic-context.dream.",
        "magic-context.dream..child",
        "magic-context.dream.child.",
        "magic-context.dream.two words",
    ] {
        wire["task"] = json!(task);
        assert_eq!(
            Request::decode(&wire).err(),
            Some(DecodeError::UnsupportedTask)
        );
    }

    wire["task"] = json!("magic-context.dream");
    assert_eq!(
        Request::decode(&wire).err(),
        Some(DecodeError::UnexpectedChatModel)
    );
}
