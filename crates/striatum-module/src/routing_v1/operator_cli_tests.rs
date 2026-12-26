use std::ffi::OsString;

use cortexkit_role_routing_conformance::fixture;
use serde_json::{json, Value};
use striatum_core::route_state_store::CredentialRefusal;
use subc_client_rs::CallError;
use subc_protocol::FrameType;

use super::super::conformance_tests::Harness;
use super::{
    broad_runner_slot, configured, configured_with, operator, prepare_runner_preview, Route,
};
use crate::operator_commands::{parse_startup_mode, StartupMode};
use crate::routing_cli::{format_call_error, Command};

fn command(args: &[&str]) -> Command {
    match parse_startup_mode(args.iter().map(OsString::from)).unwrap() {
        StartupMode::Routing(command) => command,
        mode => panic!("expected a routing command, got {mode:?}"),
    }
}

fn request(command: &Command) -> Value {
    serde_json::from_slice(&command.request_body().unwrap()).unwrap()
}

#[test]
fn fences_sends_only_the_named_credential() {
    assert_eq!(
        request(&command(&[
            "--json",
            "fences",
            "clear",
            "apikey:test",
            "--module",
            "striatum-test"
        ])),
        json!({"method": "route.clear_credential_fences", "params": {"credentialId": "apikey:test"}})
    );
}

#[test]
fn what_if_sends_the_ordered_iq_sweep_and_advanced_params() {
    assert_eq!(
        request(&command(&[
            "what-if",
            "summary",
            "--iq",
            "75.25",
            "--iq",
            "5",
            "--eq",
            "21.5",
            "--runner",
            "broca",
            "--params",
            r#"{"policy_patch":{"models":{}},"panel":{"class":"critique"}}"#,
        ])),
        json!({"method": "route.what_if", "params": {
            "consumer": "summary", "iqs": [75.25, 5.0], "eq": 21.5, "runner": "broca",
            "policy_patch": {"models": {}}, "panel": {"class":"critique"},
        }})
    );
    assert_eq!(
        request(&command(&["what-if", "summary"])),
        json!({"method": "route.what_if", "params": {
            "consumer": "summary", "iqs": [0, 10, 20, 30, 40, 50, 60, 70, 80, 90, 100]
        }})
    );
}

/// The options come from each command's help, so one that is added later is
/// checked as well.
#[test]
fn an_option_given_twice_is_refused_unless_it_is_a_list() {
    const ONCE: &str = "may only be specified once";
    for (command, argument) in [
        (&["fences", "clear"][..], "apikey:test"),
        (&["what-if"][..], "summary"),
    ] {
        let parse = |options: &[&str]| {
            let args = [command, &[argument], options].concat();
            parse_startup_mode(args.into_iter().map(OsString::from))
        };
        let refusal = |options: &[&str]| {
            parse(options)
                .err()
                .map_or_else(String::new, |error| error.to_string())
        };
        let Ok(StartupMode::RoutingHelp(usage)) = parse(&["--help"]) else {
            panic!("{command:?} prints its help");
        };
        let options: Vec<_> = usage
            .lines()
            .map(str::trim)
            .filter(|line| line.starts_with("--"))
            .collect();
        assert!(options.len() > 2, "{command:?}: {options:?}");
        for option in options {
            let mut words = option.split_whitespace();
            let name = words.next().unwrap();
            let mut given = vec![name];
            if words.next().is_some_and(|word| word.starts_with('<')) {
                given.push(if name == "--params" { "{}" } else { "1" });
            }
            let refused = refusal(&given);
            assert!(!refused.contains(ONCE), "{command:?}: {refused}");
            let refused = refusal(&given.repeat(2));
            assert_eq!(
                refused.contains(&format!("{name} {ONCE}")),
                name != "--iq",
                "{command:?} {name}: {refused}"
            );
        }
    }
}

#[test]
fn what_if_rejects_conflicting_or_malformed_advanced_params() {
    for (args, expected) in [
        (
            &["--params", r#"{"consumer":"other"}"#][..],
            r#""consumer" conflicts with <consumer>"#,
        ),
        (
            &["--params", r#"{"iqs":[20]}"#, "--iq", "10"][..],
            r#""iqs" conflicts with --iq"#,
        ),
        (
            &["--runner", "broca", "--params", r#"{"runner":"other"}"#][..],
            r#""runner" conflicts with --runner"#,
        ),
        (
            &["--eq", "20", "--params", r#"{"eq":10}"#][..],
            r#""eq" conflicts with --eq"#,
        ),
        (&["--params", "[]"][..], "--params requires a JSON object"),
    ] {
        let error = parse_startup_mode(
            ["what-if", "summary"]
                .into_iter()
                .chain(args.iter().copied())
                .map(OsString::from),
        )
        .unwrap_err()
        .to_string();
        assert!(error.contains(expected), "{args:?}: {error}");
    }
}

#[test]
fn what_if_with_a_kind_sends_a_media_preview_with_only_the_given_levels() {
    let kind = ["what-if", "colliculus", "--params", r#"{"kind":"image"}"#];
    assert_eq!(
        request(&command(&kind)),
        json!({"method": "route.what_if", "params": {
            "consumer": "colliculus", "kind": "image", "requirements": {},
            "privacy": "remote_allowed",
        }})
    );
    let given = r#"{"kind":"image","privacy":"local_only","requirements":{"size":"1024x1024"}}"#;
    assert_eq!(
        request(&command(&[
            "what-if",
            "colliculus",
            "--iq",
            "80",
            "--iq",
            "20",
            "--params",
            given
        ])),
        json!({"method": "route.what_if", "params": {
            "consumer": "colliculus", "kind": "image", "requirements": {"size":"1024x1024"},
            "privacy": "local_only", "iqs": [80.0, 20.0],
        }})
    );
}

#[tokio::test]
async fn what_if_previews_a_media_task_and_leaves_an_unknown_kind_to_routing() {
    super::super::describe::with_candidate_capabilities(&["select_kind", "select_media"], async {
        let harness = Harness::new("media-what-if-cli");
        harness.edit_config(|config| {
            config["consumers"] = json!({"colliculus":{"owner":"colliculus","pay_per_token":true}});
        });
        super::super::consumers::replace_catalog(&json!([
            {"module_id":"colliculus","nonce_verified":true,"role_declarations":{
                "media-provider/v1":{"engines":[{
                    "kind":"image", "provider":"media-vendor", "model":"painter", "local":true,
                    "formats":["image/png"], "languages":["en"], "latency_class":"batch"
                }]},
                "routing/v1":{"consumers":[{"name":"colliculus.image"}]}
            }}
        ]));
        let direct = operator(&harness).await;
        let what_if = |extra: &[&str]| {
            command(&[&["what-if", "colliculus.image", "--params"][..], extra].concat())
        };

        for (args, expected) in [
            (
                &[r#"{"kind":"image"}"#][..],
                "No IQ level: media-vendor/painter grade=- cost-usd=-",
            ),
            (
                &[r#"{"kind":"image"}"#, "--iq", "20", "--iq", "80.5"][..],
                "IQ 20: media-vendor/painter grade=- cost-usd=-\n\
                 IQ 80.5: media-vendor/painter grade=- cost-usd=-",
            ),
            (
                &[r#"{"kind":"video"}"#][..],
                "No IQ level: no pick (no_route)",
            ),
        ] {
            let preview = what_if(args);
            let (frame, reply) = call(&direct, &preview).await;
            assert_eq!(
                frame,
                FrameType::Response,
                "{}",
                String::from_utf8_lossy(&reply)
            );
            assert_eq!(preview.render_reply(&reply).unwrap(), expected);
            let as_json = what_if(&[args, &["--json"]].concat());
            assert_eq!(
                serde_json::from_str::<Value>(&as_json.render_reply(&reply).unwrap()).unwrap(),
                serde_json::from_slice::<Value>(&reply).unwrap()["result"]
            );
        }

        let (frame, reply) = call(&direct, &what_if(&[r#"{"kind":"hologram"}"#])).await;
        assert_eq!(frame, FrameType::Error);
        let body: subc_protocol::ErrorBody = serde_json::from_slice(&reply).unwrap();
        assert_eq!(body.code, "invalid_request");
        assert_eq!(body.detail.as_ref().unwrap()["field"], "kind");
    })
    .await;
}

async fn call(route: &Route, command: &Command) -> (FrameType, Vec<u8>) {
    let request = request(command);
    route
        .call_raw(request["method"].as_str().unwrap(), &request["params"])
        .await
}

#[tokio::test]
async fn fences_formats_real_cleared_and_empty_replies() {
    let (harness, _) = configured().await;
    let direct = operator(&harness).await;
    for provider in ["example-one", "example-two"] {
        crate::credential_fences::record(
            harness.store(),
            &harness.credentials(),
            &CredentialRefusal {
                provider_id: provider.into(),
                credential_id: "apikey:test".into(),
                code: "billing_exhausted".into(),
            },
            crate::now_ms() as i64,
        )
        .unwrap();
    }
    let now = crate::now_ms() as i64;
    harness
        .store()
        .record_transient_account_route_fence(&striatum_store::AccountRouteFence {
            provider: "example-one".into(),
            credential_id: "apikey:test".into(),
            model: "model-a".into(),
            until_ms: now + 60_000,
            decision_id: String::new(),
            recorded_at: now,
        })
        .unwrap();
    let clear = command(&["fences", "clear", "apikey:test"]);
    let (ty, lifted) = call(&direct, &clear).await;
    assert_eq!(ty, FrameType::Response);
    let output = clear.render_reply(&lifted).unwrap();
    assert_eq!(
        output,
        "The vault lists no login named apikey:test.\n\
         These blocks on apikey:test were cleared:\n\
         - example-one: The provider refused this login.\n\
         - example-one/model-a: Requests for this model failed on this login, so it's paused for \
         a while.\n\
         - example-two: The provider refused this login."
    );
    println!("{output}");

    let json_clear = command(&["fences", "clear", "apikey:test", "--json"]);
    assert_eq!(
        serde_json::from_str::<Value>(&json_clear.render_reply(&lifted).unwrap()).unwrap(),
        json!({
            "credentialId": "apikey:test",
            "listed": false,
            "lifted": [
                {"providerId": "example-one", "code": "billing_exhausted"},
                {"providerId": "example-two", "code": "billing_exhausted"},
            ],
            "cleared": [
                {"providerId": "example-one", "model": null, "kind": "credential",
                    "reason": "The provider refused this login."},
                {"providerId": "example-one", "model": "model-a", "kind": "transient_route",
                    "reason": "Requests for this model failed on this login, so it's paused for a while."},
                {"providerId": "example-two", "model": null, "kind": "credential",
                    "reason": "The provider refused this login."},
            ],
        })
    );

    let (ty, empty) = call(&direct, &clear).await;
    assert_eq!(ty, FrameType::Response);
    let output = clear.render_reply(&empty).unwrap();
    assert_eq!(
        output,
        "The vault lists no login named apikey:test.\nNothing was blocked on apikey:test."
    );
    println!("{output}");
}

#[tokio::test]
async fn what_if_formats_a_real_sweep_reply() {
    let (harness, _) = configured_with(|harness| {
        crate::tests::install_archived_catalog_fixture(harness.store());
    })
    .await;
    prepare_runner_preview(&harness);
    let direct = operator(&harness).await;
    let advanced = json!({
        "policy_patch": {"models": {"example-provider/model-b": {"pin_only":true}}},
        "runner_declarations": {"broca": broad_runner_slot()},
    })
    .to_string();
    let args = [
        "what-if",
        fixture::SUMMARY,
        "--iq",
        "0",
        "--iq",
        "5",
        "--params",
        &advanced,
    ];
    let sweep = command(&args);
    let (ty, reply) = call(&direct, &sweep).await;
    assert_eq!(
        ty,
        FrameType::Response,
        "{}",
        String::from_utf8_lossy(&reply)
    );
    let output = sweep.render_reply(&reply).unwrap();
    assert_eq!(
        output,
        concat!(
            "IQ 0: example-subscription/model-d effort=- tier=- account-class=-\n",
            "IQ 5: example-subscription/model-d effort=- tier=- account-class=-"
        )
    );
    println!("{output}");

    let json_sweep = command(&[&args[..], &["--json"]].concat());
    let output = serde_json::from_str::<Value>(&json_sweep.render_reply(&reply).unwrap()).unwrap();
    assert_eq!(
        output,
        serde_json::from_slice::<Value>(&reply).unwrap()["result"]
    );
}

#[tokio::test]
async fn not_permitted_from_the_handler_includes_a_shell_hint() {
    let (_, non_operator) = configured().await;
    let sweep = command(&["what-if", fixture::SUMMARY, "--json"]);
    let (ty, reply) = call(&non_operator, &sweep).await;
    assert_eq!(ty, FrameType::Error);
    let body: subc_protocol::ErrorBody = serde_json::from_slice(&reply).unwrap();
    assert_eq!(body.code, "not_permitted");
    let original_message = body.message.clone();
    let error = format_call_error(CallError::Module(body)).to_string();
    assert_eq!(error, format!("not_permitted: {original_message}\nRun this command from your own shell on this computer."));
}
