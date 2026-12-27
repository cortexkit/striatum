use super::{fixture, ids, picker_params, query_harness, reserved};
use crate::routing_clock::InjectedClock;
use crate::routing_v1::runners::DescribeCache;
use cortexkit_claustrum_client::{
    ListedCredential, ListedCredentialCondition, ScopedCredentialListing,
};
use serde_json::{json, Value};
use std::sync::Arc;
use subc_protocol::FrameType;

const RUNNER: &str = "example-picker";
const FIRST: &str = "example-first";
const SECOND: &str = "example-second";
const ATTACH: &str = "example-attach";
const NON_STARTING: &str = "example-attach-only";
const NOW: u64 = 1_800_000_000_000;
const MINUTE: u64 = 60_000;

fn observe_catalog(harness: &super::Harness) {
    let modules = json!([
        {"module_id":RUNNER,"nonce_verified":true,"role_declarations":{"routing/v1":{"runner":{
            "follows_account_choice":true, "harnesses":[FIRST, SECOND, ATTACH],
            "harness_limits":{ATTACH:{"starts_sessions":false}}
        }}}},
        {"module_id":NON_STARTING,"nonce_verified":true,"role_declarations":{"routing/v1":{"runner":{
            "follows_account_choice":true, "starts_sessions":false
        }}}}
    ]);
    DescribeCache::default().catalog(
        &modules,
        &[],
        &mut harness.credentials().lock().unwrap(),
        crate::now_ms() as i64,
    );
}

fn picker() -> Arc<super::Harness> {
    let (harness, _) = fixture();
    observe_catalog(&harness);
    harness
}

fn publish(harness: &super::Harness, lists: Value) {
    harness.publish_runner_serves(
        RUNNER,
        &json!({"generation":"example-list","harnesses":lists}),
    );
}

fn first_model() -> Value {
    json!([{"provider":"openai","models":["a-head"]}])
}

fn relist(harness: &super::Harness, view: &str, rows: Vec<ListedCredential>) {
    assert!(harness.credentials().lock().unwrap().apply_listing(
        &ScopedCredentialListing {
            view: view.into(),
            credentials: rows,
            grant_tuples: crate::broca_credentials::every_permission(),
            ..Default::default()
        },
        crate::now_ms(),
    ));
}

/// Compare `cases` byte for byte with `file` of a published sample set. With
/// `variable` set, write them instead: to the folder it names, or for `1` to the
/// set itself.
fn check_samples(set: &str, file: &str, variable: &str, cases: &serde_json::Map<String, Value>) {
    use sha2::{Digest, Sha256};
    use std::{
        fs,
        path::{Path, PathBuf},
    };

    let directory = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors")
        .join(set);
    let output = std::env::var_os(variable).map(|path| {
        if path == "1" {
            directory.clone()
        } else {
            PathBuf::from(path)
        }
    });
    let bytes = serde_json::to_vec(cases).unwrap();
    let sums = format!("{:x}  {file}\n", Sha256::digest(&bytes));
    if let Some(output) = output {
        fs::create_dir_all(&output).unwrap();
        fs::write(output.join(file), bytes).unwrap();
        fs::write(output.join("SHA256SUMS"), sums).unwrap();
    } else {
        assert_eq!(bytes, fs::read(directory.join(file)).unwrap());
        assert_eq!(
            sums,
            fs::read_to_string(directory.join("SHA256SUMS")).unwrap()
        );
    }
}

fn check_empty(reply: &Value, reason: Option<&str>) {
    assert_eq!(reply["models"], json!([]), "{reply}");
    assert_eq!(
        reply.get("empty").cloned(),
        reason.map(|reason| json!({"reason":reason})),
        "{reply}"
    );
}

#[tokio::test]
async fn picker_reports_list_pending_until_models_arrive() {
    let _clock = InjectedClock::set(NOW);
    let harness = picker();
    for selected in [None, Some(FIRST)] {
        check_empty(
            &query_harness(&harness, RUNNER, selected).await,
            Some("list_pending"),
        );
    }
    publish(&harness, json!({FIRST:first_model()}));
    for selected in [None, Some(FIRST)] {
        let reply = query_harness(&harness, RUNNER, selected).await;
        assert_eq!(ids(&reply), ["openai/a-head"]);
        assert!(reply.get("empty").is_none(), "{reply}");
    }
    for runner in ["example-unknown", NON_STARTING] {
        check_empty(&query_harness(&harness, runner, None).await, None);
    }
}

#[tokio::test]
async fn picker_reports_no_login_and_settings_exclusions_with_current_lists() {
    let _clock = InjectedClock::set(NOW);
    let harness = picker();
    let logins = harness
        .credentials()
        .lock()
        .unwrap()
        .listed_credentials()
        .to_vec();
    publish(&harness, json!({FIRST:first_model(), SECOND:[]}));
    relist(&harness, "example-no-login", vec![]);
    for selected in [None, Some(FIRST)] {
        check_empty(
            &query_harness(&harness, RUNNER, selected).await,
            Some("no_login_fits"),
        );
    }
    let mut signed_out = logins
        .iter()
        .find(|row| row.id == "openai-account")
        .unwrap()
        .clone();
    signed_out.condition = Some(ListedCredentialCondition {
        reason: "needs_reauth".into(),
        since_ms: NOW as _,
    });
    relist(&harness, "example-signed-out", vec![signed_out]);
    check_empty(
        &query_harness(&harness, RUNNER, Some(FIRST)).await,
        Some("no_login_fits"),
    );

    relist(&harness, "example-restored", logins);
    harness.edit_config(|config| config["providers"]["openai"]["not_for"] = json!(["head"]));
    for selected in [None, Some(FIRST)] {
        check_empty(
            &query_harness(&harness, RUNNER, selected).await,
            Some("switched_off"),
        );
    }
    // The second program lists nothing although a login works: it may not be
    // installed, and then no login would help.
    check_empty(&query_harness(&harness, RUNNER, Some(SECOND)).await, None);
}

/// A program that isn't installed lists no provider at all.
#[tokio::test]
async fn picker_names_a_missing_login_for_an_empty_list_only_without_a_working_login() {
    let _clock = InjectedClock::set(NOW);
    let harness = picker();
    let logins = harness
        .credentials()
        .lock()
        .unwrap()
        .listed_credentials()
        .to_vec();
    publish(&harness, json!({FIRST:[], SECOND:[]}));
    for selected in [None, Some(FIRST)] {
        check_empty(&query_harness(&harness, RUNNER, selected).await, None);
    }

    let mut signed_out = logins
        .iter()
        .find(|row| row.id == "openai-account")
        .unwrap()
        .clone();
    signed_out.condition = Some(ListedCredentialCondition {
        reason: "needs_reauth".into(),
        since_ms: NOW as _,
    });
    let mut no_model_key = logins[0].clone();
    no_model_key.id = "example-search-key".into();
    no_model_key.categories = vec!["web-search".into()];
    for (view, rows) in [
        ("example-no-login", vec![]),
        ("example-signed-out", vec![signed_out]),
        ("example-search-only", vec![no_model_key]),
    ] {
        relist(&harness, view, rows);
        for selected in [None, Some(FIRST)] {
            check_empty(
                &query_harness(&harness, RUNNER, selected).await,
                Some("no_login_fits"),
            );
        }
    }
}

#[tokio::test]
async fn picker_missing_window_expires_and_restarts_after_a_new_list() {
    let _clock = InjectedClock::set(NOW);
    let harness = picker();
    for (elapsed, expected) in [
        (3 * MINUTE - 1, Some("list_pending")),
        (3 * MINUTE + 1, None),
    ] {
        let _clock = InjectedClock::set(NOW + elapsed);
        observe_catalog(&harness);
        for selected in [None, Some(FIRST)] {
            check_empty(&query_harness(&harness, RUNNER, selected).await, expected);
        }
    }

    let arrived = NOW + 4 * MINUTE;
    let _clock = InjectedClock::set(arrived);
    publish(&harness, json!({FIRST:first_model()}));
    assert_eq!(
        ids(&query_harness(&harness, RUNNER, Some(FIRST)).await),
        ["openai/a-head"]
    );
    // The list runs out because the runner stopped answering.
    DescribeCache::default().reply(
        RUNNER,
        None,
        &mut harness.credentials().lock().unwrap(),
        (arrived + MINUTE) as i64,
    );
    for (elapsed, expected) in [
        (5 * MINUTE + 1, Some("list_pending")),
        (8 * MINUTE + 1, None),
    ] {
        let _clock = InjectedClock::set(arrived + elapsed);
        for selected in [None, Some(FIRST)] {
            check_empty(&query_harness(&harness, RUNNER, selected).await, expected);
        }
    }
}

#[tokio::test(start_paused = true)]
async fn picker_has_a_list_read_that_ran_out_while_the_computer_slept() {
    let _clock = InjectedClock::set(NOW);
    let harness = picker();
    publish(&harness, json!({FIRST:first_model()}));
    let _awake = InjectedClock::set(NOW + 60 * MINUTE);
    let wake = harness
        .credentials()
        .lock()
        .unwrap()
        .runner_catalog_wake
        .clone();
    let (reply, ()) = tokio::join!(query_harness(&harness, RUNNER, Some(FIRST)), async {
        // Tokio's paused clock runs on only once the picker has its answer.
        let minute = std::time::Duration::from_secs(60);
        if tokio::time::timeout(minute, wake.notified()).await.is_ok() {
            publish(&harness, json!({FIRST:first_model()}));
        }
    });
    assert_eq!(ids(&reply), ["openai/a-head"]);
}

/// Runners send no notice when a program was installed.
#[tokio::test]
async fn an_empty_picker_has_the_runners_asked_again() {
    let _clock = InjectedClock::set(NOW);
    let harness = picker();
    let wake = harness
        .credentials()
        .lock()
        .unwrap()
        .runner_logins_wake
        .clone();
    let woken = || async {
        tokio::time::timeout(std::time::Duration::ZERO, wake.notified())
            .await
            .is_ok()
    };
    publish(&harness, json!({FIRST:first_model(), SECOND:[]}));
    // Installing the logins has woken the reader before.
    let _ = woken().await;

    query_harness(&harness, RUNNER, Some(FIRST)).await;
    assert!(!woken().await, "a picker with models");

    check_empty(&query_harness(&harness, RUNNER, Some(SECOND)).await, None);
    assert!(woken().await);
    check_empty(&query_harness(&harness, RUNNER, Some(SECOND)).await, None);
    assert!(!woken().await, "a page that asks again at once");
    let _later = InjectedClock::set(NOW + MINUTE / 2);
    check_empty(&query_harness(&harness, RUNNER, Some(SECOND)).await, None);
    assert!(woken().await);

    let _much_later = InjectedClock::set(NOW + MINUTE);
    harness.edit_config(|config| config["providers"]["openai"]["not_for"] = json!(["head"]));
    check_empty(
        &query_harness(&harness, RUNNER, Some(FIRST)).await,
        Some("switched_off"),
    );
    assert!(!woken().await, "a picker that the settings empty");
}

#[tokio::test]
async fn picker_judges_current_lists_when_other_starting_harnesses_never_answer() {
    let _clock = InjectedClock::set(NOW);
    let harness = picker();
    let logins = harness
        .credentials()
        .lock()
        .unwrap()
        .listed_credentials()
        .to_vec();
    harness.edit_config(|config| config["providers"]["openai"]["not_for"] = json!(["head"]));
    publish(&harness, json!({FIRST:first_model()}));
    check_empty(
        &query_harness(&harness, RUNNER, None).await,
        Some("list_pending"),
    );
    check_empty(
        &query_harness(&harness, RUNNER, Some(FIRST)).await,
        Some("switched_off"),
    );

    let _clock = InjectedClock::set(NOW + 60 * MINUTE);
    relist(&harness, "example-renewed-logins", logins);
    publish(&harness, json!({FIRST:first_model()}));
    check_empty(
        &query_harness(&harness, RUNNER, None).await,
        Some("switched_off"),
    );
    check_empty(&query_harness(&harness, RUNNER, Some(SECOND)).await, None);

    // Omitting FIRST from a later reply does not invalidate its retained list.
    publish(&harness, json!({SECOND:[]}));
    check_empty(
        &query_harness(&harness, RUNNER, Some(FIRST)).await,
        Some("switched_off"),
    );
}

#[tokio::test]
async fn picker_gateway_key_counts_only_on_the_harness_that_lists_it() {
    use crate::routing_v1::gateway_tests::{fixture, RUNNER};

    let harness = fixture();
    let rows = harness
        .credentials()
        .lock()
        .unwrap()
        .listed_credentials()
        .iter()
        .filter(|row| row.auth_method.as_deref() == Some("gateway"))
        .cloned()
        .collect::<Vec<_>>();
    assert_eq!(rows.len(), 1);
    relist(&harness, "example-gateway-only", rows);
    check_empty(
        &query_harness(&harness, RUNNER, Some("direct-api")).await,
        Some("no_login_fits"),
    );
    let reply = query_harness(&harness, RUNNER, Some("claude-code")).await;
    assert_eq!(ids(&reply), ["anthropic-gw-acme/claude"]);
    assert!(reply.get("empty").is_none(), "{reply}");
}

/// The vault leaves out the keys that routing may not list, without a refusal.
#[tokio::test]
async fn a_withheld_gateway_key_is_named_instead_of_a_missing_login() {
    use crate::routing_v1::gateway_tests::{fixture, RUNNER};

    const GATEWAY: &str = "anthropic-gw-acme";
    let _clock = InjectedClock::set(NOW);
    let harness = fixture();
    let mut cases = serde_json::Map::new();
    let rows = harness
        .credentials()
        .lock()
        .unwrap()
        .listed_credentials()
        .iter()
        .filter(|row| row.auth_method.as_deref() != Some("gateway"))
        .cloned()
        .collect::<Vec<_>>();
    let runner = harness.bind(reserved(RUNNER), None).await;
    let (every, withheld) = (
        crate::broca_credentials::every_permission(),
        json!(["llm-gateway"]),
    );
    let without_gateways = every
        .iter()
        .filter(|grant| grant.selector != "llm-gateway")
        .cloned()
        .collect();
    for (view, grant_tuples, reason) in [
        ("example-withheld", without_gateways, "keys_withheld"),
        ("example-key-deleted", every, "no_login_fits"),
    ] {
        harness.credentials().lock().unwrap().apply_listing(
            &ScopedCredentialListing {
                view: view.into(),
                credentials: rows.clone(),
                grant_tuples,
                ..Default::default()
            },
            crate::now_ms(),
        );
        let is_withheld = reason == "keys_withheld";
        let mut reply = query_harness(&harness, RUNNER, Some("claude-code")).await;
        assert_eq!(reply["models"], json!([]), "{reply}");
        assert_eq!(reply["empty"]["reason"], reason, "{reply}");
        assert_eq!(
            reply["empty"].get("categories"),
            is_withheld.then_some(&withheld),
            "{reply}"
        );

        let params = json!({"provider":GATEWAY, "model":"claude",
            "conversation_key":view, "admission_id":view});
        let (ty, refused) = runner.call("route.account_for", &params).await;
        assert_eq!(ty, FrameType::Error, "{refused}");
        if is_withheld {
            assert_eq!(refused["code"], "auth_required", "{refused}");
            let legacy = crate::causes::common::tests::paired(
                "gateway-keys-withheld",
                refused,
                json!([{"code":"keys_withheld","group":"permission","values":{"category":"llm-gateway"}}]),
                false,
            );
            assert_eq!(
                legacy["detail"],
                json!({"cause":"keys_withheld", "categories":withheld}),
                "{legacy}"
            );
            assert_eq!(
                reply.as_object_mut().unwrap().remove("causes"),
                Some(json!([{"code":"keys_withheld", "group":"permission",
                    "values":{"category":"llm-gateway"}}])),
            );
            for (case, method, params, reply) in [
                (
                    "head-choices",
                    "route.head_choices",
                    picker_params(RUNNER, Some("claude-code")),
                    json!({"result":reply}),
                ),
                ("account-for", "route.account_for", params, legacy),
            ] {
                cases.insert(
                    case.into(),
                    json!({"request":{"method":method, "params":params}, "reply":reply}),
                );
            }
        } else {
            assert!(refused["detail"].get("cause").is_none(), "{refused}");
        }
    }
    check_samples(
        "route-keys-withheld-v1",
        "withheld.json",
        "UPDATE_ROUTE_KEYS_WITHHELD_VECTORS",
        &cases,
    );
}

#[tokio::test]
async fn serving_bytes_match_empty_picker_vectors() {
    let _clock = InjectedClock::set(NOW);
    let harness = picker();
    let logins = harness
        .credentials()
        .lock()
        .unwrap()
        .listed_credentials()
        .to_vec();
    let route = harness.bind(reserved("occipital"), None).await;
    let mut cases = serde_json::Map::new();
    for (case, runner, reason) in [
        ("list-pending", RUNNER, Some("list_pending")),
        ("no-login-fits", RUNNER, Some("no_login_fits")),
        ("switched-off", RUNNER, Some("switched_off")),
        ("unknown-runner", "example-unknown", None),
    ] {
        match case {
            "no-login-fits" => {
                publish(&harness, json!({FIRST:first_model(), SECOND:[]}));
                relist(&harness, "example-no-login", vec![]);
            }
            "switched-off" => {
                relist(&harness, "example-restored", logins.clone());
                harness.edit_config(|config| {
                    config["providers"]["openai"]["not_for"] = json!(["head"])
                });
            }
            _ => {}
        }
        let request = json!({"method":"route.head_choices","params":picker_params(runner, None)});
        let (ty, mut reply) = route.call("route.head_choices", &request["params"]).await;
        assert_eq!(ty, FrameType::Response, "{reply}");
        check_empty(&reply["result"], reason);
        let expected = match case {
            "list-pending" => Some(json!([{"code":"model_list_pending", "group":"wait",
                "values":{"module":{"id":RUNNER}}}])),
            "no-login-fits" => Some(json!([{"code":"no_matching_login", "group":"sign_in"}])),
            "switched-off" => Some(json!([{"code":"model_choice_disabled", "group":"settings"}])),
            "unknown-runner" => None,
            _ => unreachable!("unknown picker fixture: {case}"),
        };
        assert_eq!(
            reply["result"].as_object_mut().unwrap().remove("causes"),
            expected,
            "{case}",
        );
        cases.insert(case.into(), json!({"request":request,"reply":reply}));
    }
    check_samples(
        "route-head-choices-empty-v1",
        "empty.json",
        "UPDATE_ROUTE_HEAD_CHOICES_EMPTY_VECTORS",
        &cases,
    );
}

/// Another login would change nothing for a model that a chat can't use.
#[tokio::test]
async fn picker_gives_no_reason_when_a_working_login_serves_unusable_models() {
    let _clock = InjectedClock::set(NOW);
    let harness = picker();
    for model in ["unscored", "deprecated", "no-tools"] {
        publish(
            &harness,
            json!({FIRST:[{"provider":"openai","models":[model]}], SECOND:[]}),
        );
        for selected in [None, Some(FIRST)] {
            check_empty(&query_harness(&harness, RUNNER, selected).await, None);
        }
        check_empty(&query_harness(&harness, RUNNER, Some(SECOND)).await, None);
    }
    relist(&harness, "example-no-login", vec![]);
    check_empty(
        &query_harness(&harness, RUNNER, None).await,
        Some("no_login_fits"),
    );
}

#[tokio::test]
async fn picker_gives_no_reason_when_the_vaults_list_is_too_old() {
    let _clock = InjectedClock::set(NOW);
    let harness = picker();
    let _later = InjectedClock::set(NOW + 25 * 60 * MINUTE);
    observe_catalog(&harness);
    publish(&harness, json!({FIRST:first_model(), SECOND:[]}));
    for selected in [None, Some(FIRST)] {
        check_empty(&query_harness(&harness, RUNNER, selected).await, None);
    }
}
