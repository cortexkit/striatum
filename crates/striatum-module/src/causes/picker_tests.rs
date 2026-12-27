use cortexkit_causes::Causes;
use cortexkit_claustrum_client::ScopedCredentialListing;
use cortexkit_role_routing::head_choices::{
    check_head_choices, parse_head_choices_request, HeadChoicesAnswer,
};
use serde_json::{json, Value};
use subc_protocol::FrameType;

use super::super::conformance_tests::{Harness, Route};
use crate::broca_credentials::{every_permission, GATEWAY_KEYS, MODEL_KEYS};
use crate::routing_v1::runners::DescribeCache;

const RUNNER: &str = "example-picker";
const ALPHA: &str = "example-alpha";
const BETA: &str = "example-beta";
const CONSUMER: &str = "example-operator.summary";
const NOW: u64 = 1_800_000_000_000;

fn prepare(harness: &Harness) {
    harness.install_facts(&[crate::tests::fact("openai", "example-chat")]);
    let catalog = json!({
        "catalog_version": 41, "resolved_at_ms": 123,
        "models":{"openai/example-chat":{"existence":"present", "capability.tool_call":true}}
    });
    let snapshot =
        crate::fusiform_catalog::decode_catalog_get(&serde_json::to_vec(&catalog).unwrap())
            .unwrap();
    let (updates, cursor) = snapshot.parts();
    harness
        .store()
        .apply_fusiform_catalog(updates, cursor)
        .unwrap();
    let modules = json!([{
        "module_id":RUNNER, "nonce_verified":true, "role_declarations":{"routing/v1":{"runner":{
            "follows_account_choice":true, "harnesses":[ALPHA,BETA]
        }}}
    }]);
    let shared = harness.credentials();
    let mut credentials = shared.lock().unwrap();
    credentials.catalog_snapshot = Some(snapshot);
    DescribeCache::default().catalog(&modules, &[], &mut credentials, NOW as i64);
    super::super::consumers::replace_catalog(&json!([{
        "module_id":"example-operator", "nonce_verified":true,
        "role_declarations":{"routing/v1":{"consumers":[{"name":CONSUMER}]}}
    }]));
}

fn relist(harness: &Harness, view: &str, withhold: bool) {
    let mut grants = every_permission();
    if withhold {
        grants.retain(|grant| ![MODEL_KEYS, GATEWAY_KEYS].contains(&grant.selector.as_str()));
    }
    assert!(harness.credentials().lock().unwrap().apply_listing(
        &ScopedCredentialListing {
            view: view.into(),
            grant_tuples: grants,
            ..Default::default()
        },
        NOW,
    ));
}

fn publish(harness: &Harness, list: Value, absent: Value) {
    harness.publish_runner_serves(
        RUNNER,
        &json!({
            "generation":"example-list", "harnesses":list, "absent":absent
        }),
    );
}

fn request(runner: &str, selected: Option<&str>) -> Value {
    let mut params = json!({"runner_module":runner});
    if let Some(selected) = selected {
        params["harness"] = json!(selected);
    }
    params
}

fn empty(runner: &str, reason: Option<Value>) -> Value {
    let mut answer = json!({"result":{"catalog_version":"41", "runner_module":runner,"models":[]}});
    if let Some(reason) = reason {
        answer["result"]["empty"] = reason;
    }
    answer
}

struct PickerChecks<'a> {
    route: &'a Route,
    samples: serde_json::Map<String, Value>,
}

impl PickerChecks<'_> {
    async fn pair(&mut self, label: &str, params: Value, expected: Value) {
        let canonical = match label {
            "pending" => Some(
                r#"[{"code":"model_list_pending","group":"wait","values":{"module":{"id":"example-picker"}}}]"#,
            ),
            "mixed-program-absence" => Some(
                r#"[{"code":"program_missing","group":"not_found","values":{"module":{"id":"example-picker"}}}]"#,
            ),
            "selected-disabled-program" => Some(
                r#"[{"code":"program_disabled","group":"settings","values":{"module":{"id":"example-picker"}}}]"#,
            ),
            "no-fitting-login" => Some(r#"[{"code":"no_matching_login","group":"sign_in"}]"#),
            "two-withheld-categories" => Some(concat!(
                r#"[{"code":"keys_withheld","group":"permission","values":{"category":"llm-provider"}},"#,
                r#"{"code":"keys_withheld","group":"permission","values":{"category":"llm-gateway"}}]"#,
            )),
            "settings-exclusion-outranks-withheld" => {
                Some(r#"[{"code":"model_choice_disabled","group":"settings"}]"#)
            }
            "unknown-runner" | "nonempty" => None,
            _ => panic!("no cause expectation for {label}"),
        };
        let (ty, body) = self.route.call_raw("route.head_choices", &params).await;
        assert_eq!(
            ty,
            FrameType::Response,
            "{label}: {}",
            String::from_utf8_lossy(&body)
        );
        let actual: Value = serde_json::from_slice(&body).unwrap();
        let mut stripped = actual.clone();
        let causes = stripped["result"].as_object_mut().unwrap().remove("causes");
        if let Some(canonical) = canonical {
            let wire = causes.unwrap_or_else(|| panic!("{label}: picker result is missing causes"));
            assert_eq!(
                wire,
                serde_json::from_str::<Value>(canonical).unwrap(),
                "{label}"
            );
            let causes: Causes = serde_json::from_value(wire).unwrap();
            assert_eq!(
                serde_json::to_string(&causes).unwrap(),
                canonical,
                "{label}"
            );
            for entry in causes {
                entry.check().unwrap();
                crate::causes::registered_list().allows(&entry).unwrap();
                assert!(entry.started.is_none(), "{label}");
            }
        } else {
            assert!(causes.is_none(), "{label}: {actual}");
        }
        assert_eq!(stripped, expected, "{label}");

        let request = parse_head_choices_request(&params).unwrap();
        let read = |result: &Value| {
            let answer: HeadChoicesAnswer = serde_json::from_value(result.clone()).unwrap();
            check_head_choices(&request, &answer).unwrap();
            serde_json::to_value(answer).unwrap()
        };
        assert_eq!(
            read(&actual["result"]),
            read(&expected["result"]),
            "{label}"
        );
        self.samples.insert(
            label.to_owned(),
            json!({
                "request":{"method":"route.head_choices", "params":params},
                "before":expected,
                "after":actual,
            }),
        );
    }
}

#[tokio::test]
async fn picker_replies_keep_their_full_legacy_shape() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = Harness::new("picker-cause-replies");
    prepare(&harness);
    relist(&harness, "example-no-login", false);
    let route = harness.bind(json!({"kind":"direct"}), None).await;
    let mut checks = PickerChecks {
        route: &route,
        samples: Default::default(),
    };

    checks
        .pair(
            "pending",
            request(RUNNER, None),
            empty(RUNNER, Some(json!({"reason":"list_pending"}))),
        )
        .await;
    checks
        .pair(
            "unknown-runner",
            request("example-unknown", None),
            empty("example-unknown", None),
        )
        .await;

    publish(
        &harness,
        json!({ALPHA:[], BETA:[]}),
        json!({ALPHA:"switched_off", BETA:"not_installed"}),
    );
    checks
        .pair(
            "mixed-program-absence",
            request(RUNNER, None),
            empty(RUNNER, Some(json!({"reason":"program_not_installed"}))),
        )
        .await;
    checks
        .pair(
            "selected-disabled-program",
            request(RUNNER, Some(ALPHA)),
            empty(RUNNER, Some(json!({"reason":"program_switched_off"}))),
        )
        .await;

    let account_model = json!([{"provider":"openai", "models":["example-chat"]}]);
    publish(&harness, json!({ALPHA:account_model, BETA:[]}), json!({}));
    checks
        .pair(
            "no-fitting-login",
            request(RUNNER, Some(ALPHA)),
            empty(RUNNER, Some(json!({"reason":"no_login_fits"}))),
        )
        .await;
    relist(&harness, "example-withheld", true);
    checks
        .pair(
            "two-withheld-categories",
            request(RUNNER, Some(ALPHA)),
            empty(
                RUNNER,
                Some(json!({
                    "reason":"keys_withheld", "categories":["llm-provider","llm-gateway"]
                })),
            ),
        )
        .await;

    let keyless_model = json!([{"provider":"openai", "models":["example-chat"], "login":"none"}]);
    publish(&harness, json!({ALPHA:keyless_model, BETA:[]}), json!({}));
    harness.edit_config(|config| config["providers"]["openai"] = json!({"pin_only":false}));
    checks
        .pair(
            "nonempty",
            request(RUNNER, Some(ALPHA)),
            json!({"result":{
                "catalog_version":"41", "runner_module":RUNNER, "models":[{
                    "provider":"openai", "model":"example-chat", "pin_only":false,
                    "variants":[], "service_tiers":["standard"]
                }]
            }}),
        )
        .await;

    harness.edit_config(|config| config["providers"]["openai"]["not_for"] = json!(["head"]));
    let disabled = empty(RUNNER, Some(json!({"reason":"switched_off"})));
    checks
        .pair(
            "settings-exclusion-outranks-withheld",
            request(RUNNER, Some(ALPHA)),
            disabled.clone(),
        )
        .await;
    let (ty, preview) = route
        .call(
            "route.what_if",
            &json!({
                "consumer":CONSUMER, "iqs":[0], "head_choices":request(RUNNER, Some(ALPHA))
            }),
        )
        .await;
    assert_eq!(ty, FrameType::Response, "{preview}");
    assert_eq!(preview["result"]["head_choices"], disabled["result"]);

    let (ty, unhosted) = route
        .call("route.head_choices", &request(RUNNER, Some("unhosted")))
        .await;
    assert_eq!(ty, FrameType::Error, "{unhosted}");
    assert_eq!(
        unhosted,
        json!({
            "code":"no_route", "message":"runner example-picker does not host harness unhosted",
            "detail":{"reason":"harness_unavailable"}
        })
    );

    let (ty, invalid) = route
        .call(
            "route.head_choices",
            &json!({"runner_module":RUNNER,"harness":42}),
        )
        .await;
    assert_eq!(ty, FrameType::Error, "{invalid}");
    assert_eq!(invalid["code"], "invalid_request");
    assert!(invalid["detail"].get("causes").is_none(), "{invalid}");

    if let Some(path) = std::env::var_os("CAPTURE_PICKER_CAUSE_PAIRS") {
        std::fs::write(path, serde_json::to_vec_pretty(&checks.samples).unwrap()).unwrap();
    }
}
