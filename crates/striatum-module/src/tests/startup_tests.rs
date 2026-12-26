//! Startup tests cover one-shot commands and the registered operation surface.

use std::ffi::OsString;

use super::*;
use crate::operator_commands::{
    capture_account_quota_reply, help_text, parse_startup_mode, version_text, StartupMode,
    KNOWN_OPTIONS,
};

// This case uses a POSIX FIFO to make a filesystem write wait for a reader.
#[cfg(unix)]
#[tokio::test(flavor = "current_thread")]
async fn account_quota_capture_keeps_current_thread_worker_free() {
    let scratch = cortexkit_test_support::ScratchDir::new("routing-quota-capture-blocked");
    let path = scratch.join("usage-get-all.json");
    assert!(std::process::Command::new("mkfifo")
        .arg(&path)
        .status()
        .unwrap()
        .success());
    let body = b"{ \"providers\": [] }\n\0unfiltered bytes".to_vec();

    // The writer is polled first and cannot open the FIFO until the sibling
    // future runs on the same async worker and starts a blocking reader.
    let (captured, saved) = tokio::join!(
        biased;
        capture_account_quota_reply(scratch.path().to_path_buf(), body.clone()),
        async {
            tokio::task::spawn_blocking(move || std::fs::read(path))
                .await.unwrap().unwrap()
        },
    );
    captured.unwrap();
    assert_eq!(saved, body);
}

#[tokio::test(flavor = "current_thread")]
async fn account_quota_capture_preserves_bytes_and_io_errors() {
    let scratch = cortexkit_test_support::ScratchDir::new("routing-quota-capture-bytes");
    let directory = scratch.join("capture");
    let path = directory.join("usage-get-all.json");
    let body = b"{ \"providers\": [] }\n\0unfiltered bytes".to_vec();
    capture_account_quota_reply(directory.clone(), body.clone())
        .await
        .unwrap();
    assert_eq!(std::fs::read(&path).unwrap(), body);

    std::fs::remove_file(&path).unwrap();
    std::fs::create_dir(&path).unwrap();
    let expected = std::fs::write(&path, &body).unwrap_err().to_string();
    let error = capture_account_quota_reply(directory, body.clone())
        .await
        .unwrap_err();
    assert_eq!(error.to_string(), format!("capture usage: {expected}"));

    let not_directory = scratch.join("file");
    std::fs::write(&not_directory, b"file").unwrap();
    let expected = std::fs::create_dir_all(&not_directory)
        .unwrap_err()
        .to_string();
    let error = capture_account_quota_reply(not_directory, body)
        .await
        .unwrap_err();
    assert_eq!(error.to_string(), format!("capture usage: {expected}"));
}

#[test]
fn startup_refuses_removed_managed_settings_flag() {
    let error =
        parse_startup_mode(["--subc", "connection.json", "--managed-settings"].map(OsString::from))
            .unwrap_err()
            .to_string();
    assert!(
        error.contains("--managed-settings has been removed"),
        "{error}"
    );
}

#[test]
fn version_flag_answers_alone_or_beside_other_flags() {
    for args in [
        vec![OsString::from("--version")],
        vec![
            OsString::from("--subc"),
            OsString::from("connection.json"),
            OsString::from("--version"),
        ],
        vec![
            OsString::from("--check-config"),
            OsString::from("--version"),
        ],
    ] {
        assert_eq!(parse_startup_mode(args).unwrap(), StartupMode::Version);
    }
    // Help still wins when both are asked for.
    assert_eq!(
        parse_startup_mode([OsString::from("--version"), OsString::from("-h")]).unwrap(),
        StartupMode::Help
    );
    let version = version_text();
    assert!(
        version.starts_with(&format!("ck-striatum {} (", env!("CARGO_PKG_VERSION"))),
        "{version}"
    );
}

#[test]
fn help_flag_wins_over_every_mode_flag() {
    for args in [
        vec![OsString::from("--help")],
        vec![OsString::from("-h")],
        vec![OsString::from("--check-config"), OsString::from("--help")],
        vec![OsString::from("--print-manifest"), OsString::from("-h")],
        vec![
            OsString::from("--print-config-schema"),
            OsString::from("--help"),
        ],
        vec![
            OsString::from("--subc"),
            OsString::from("connection.json"),
            OsString::from("--help"),
        ],
        vec![
            OsString::from("--account-quota-dry-run"),
            OsString::from("--subc"),
            OsString::from("connection.json"),
            OsString::from("-h"),
        ],
        // Help wins even next to an unknown flag: usage answers first,
        // refusal comes only from a real start attempt.
        vec![OsString::from("--bogus"), OsString::from("--help")],
    ] {
        assert_eq!(parse_startup_mode(args).unwrap(), StartupMode::Help);
    }
}

#[test]
fn unknown_options_are_refused_by_name() {
    for unknown in ["--bogus", "--halp", "-z", "--SUBC"] {
        let error = parse_startup_mode([OsString::from(unknown)])
            .unwrap_err()
            .to_string();
        assert!(
            error.contains(&format!("unknown option \"{unknown}\"")),
            "{error}"
        );
        assert!(error.contains("--help"), "{error}");
    }
    // An unknown flag next to a valid mode is still named, instead of being
    // masked by the missing-connection-file refusal it used to trigger.
    let error = parse_startup_mode([
        OsString::from("--subc"),
        OsString::from("connection.json"),
        OsString::from("--bogus"),
    ])
    .unwrap_err()
    .to_string();
    assert!(error.contains(r#"unknown option "--bogus""#), "{error}");
    assert!(error.contains("--help"), "{error}");
}

#[test]
fn known_option_values_are_never_mistaken_for_unknown_options() {
    // `--subc` and `--capture` consume the next argument as a value, even
    // when it starts with a dash, and report its absence themselves. Here
    // the first `--capture` takes the second as its directory, exactly as
    // the dry-run parser reads it; the point is neither is refused as an
    // unknown option.
    assert_eq!(
        parse_startup_mode([
            OsString::from("--account-quota-dry-run"),
            OsString::from("--subc"),
            OsString::from("--capture"),
            OsString::from("--capture"),
            OsString::from("directory"),
        ])
        .unwrap(),
        StartupMode::AccountQuotaDryRun {
            connection_file_path: std::path::PathBuf::from("--capture"),
            capture_dir: Some(std::path::PathBuf::from("--capture")),
        }
    );
    let error = parse_startup_mode([OsString::from("--subc")])
        .unwrap_err()
        .to_string();
    assert!(error.contains("--subc requires a value"), "{error}");
    // The daemon launches every module with `--subc <file>` last: flags
    // before the trailing pair still parse.
    assert_eq!(
        parse_startup_mode([
            OsString::from("--account-quota-dry-run"),
            OsString::from("--capture"),
            OsString::from("directory"),
            OsString::from("--subc"),
            OsString::from("connection.json"),
        ])
        .unwrap(),
        StartupMode::AccountQuotaDryRun {
            connection_file_path: std::path::PathBuf::from("connection.json"),
            capture_dir: Some(std::path::PathBuf::from("directory")),
        }
    );
}

#[test]
fn manifest_mode_prints_the_bare_registered_manifest() {
    assert_eq!(
        parse_startup_mode([OsString::from("--manifest")]).unwrap(),
        StartupMode::Manifest
    );
    assert!(
        parse_startup_mode([OsString::from("--manifest"), OsString::from("--subc=x")]).is_err()
    );
}

#[test]
fn help_text_describes_every_accepted_flag() {
    // The help test reads the parser's own flag table, so accepting a flag
    // without describing it here fails this test.
    let help = help_text();
    assert!(help.contains("AI Model Routing"), "{help}");
    assert!(help.contains("daemon"), "{help}");
    for flag in KNOWN_OPTIONS {
        assert!(help.contains(flag), "help must describe {flag}:\n{help}");
    }
}

#[test]
fn config_convert_is_no_command_any_more() {
    let error = parse_startup_mode(["config-convert", "in", "out"].map(OsString::from))
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("unknown subcommand \"config-convert\""),
        "{error}"
    );
}

#[test]
fn config_check_uses_startup_loader_and_refuses_unknown_config() {
    assert_eq!(
        parse_startup_mode([OsString::from("--check-config")]).unwrap(),
        StartupMode::CheckConfig
    );
    assert!(
        parse_startup_mode([OsString::from("--check-config"), OsString::from("--subc=x")]).is_err()
    );
    let scratch = cortexkit_test_support::ScratchDir::new("routing-config-check");
    let path = scratch.join("striatum.jsonc");
    check_config_at(&path).unwrap();
    let invalid = cortexkit_test_support::ScratchDir::new("routing-config-check-invalid");
    let invalid_path = invalid.join("striatum.jsonc");
    crate::test_config::write(&invalid_path, "{\"not_a_routing_setting\":true}").unwrap();
    assert!(check_config_at(&invalid_path).is_err());
}

#[test]
fn config_check_refuses_an_old_key_by_name() {
    let scratch = cortexkit_test_support::ScratchDir::new("routing-config-check-explicit");
    let path = scratch.join("striatum.jsonc");
    crate::test_config::write_raw(
        &path,
        r#"{"model_routing":{"explicit_only_providers":["anthropic-platform"]}}"#,
    )
    .unwrap();
    let error = check_config_at(&path).unwrap_err().to_string();
    assert!(error.contains("unknown field `model_routing`"), "{error}");
}

#[test]
fn manifest_declares_wire_version_and_build_provenance_contract() {
    let provenance = subc_protocol::manifest::build_provenance_from_source(
        BuildGitShaSource::Git {
            revision: "0123456789abcdef0123456789abcdef01234567",
            tree_state: GitTreeState::Clean,
        },
        None,
        None,
    )
    .unwrap();
    assert_eq!(
        provenance.wire_crate_version.as_deref(),
        Some(subc_protocol::SUBC_PROTOCOL_CRATE_VERSION)
    );
    assert_eq!(
        provenance.build_git_sha.as_deref(),
        Some("0123456789abcdef0123456789abcdef01234567")
    );

    let dirty = subc_protocol::manifest::build_provenance_from_source(
        BuildGitShaSource::Git {
            revision: "0123456789abcdef0123456789abcdef01234567",
            tree_state: GitTreeState::Dirty,
        },
        None,
        None,
    )
    .unwrap();
    assert_eq!(dirty.build_git_sha, None);
    assert_eq!(
        dirty.build_git_sha_absence_reason,
        Some(subc_protocol::manifest::BuildGitShaAbsenceReason::DeclinedDirty)
    );
}

#[test]
fn declared_provenance_follows_build_inputs() {
    let provenance = declared_provenance().unwrap();
    use subc_protocol::manifest::BuildGitShaAbsenceReason;
    if env!("PREFRONTAL_BUILD_GIT_SHA") == "unknown" {
        assert_eq!(provenance.build_git_sha, None);
        assert_eq!(
            provenance.build_git_sha_absence_reason,
            Some(BuildGitShaAbsenceReason::NeverDerived)
        );
    } else if env!("PREFRONTAL_BUILD_GIT_DIRTY") == "true" {
        assert_eq!(provenance.build_git_sha, None);
        assert_eq!(
            provenance.build_git_sha_absence_reason,
            Some(BuildGitShaAbsenceReason::DeclinedDirty)
        );
    } else {
        assert_eq!(
            provenance.build_git_sha.as_deref(),
            Some(env!("PREFRONTAL_BUILD_GIT_SHA"))
        );
    }
    assert_eq!(
        provenance.wire_crate_version.as_deref(),
        Some(subc_protocol::SUBC_PROTOCOL_CRATE_VERSION)
    );
    assert_eq!(
        provenance.build_lock_digest.as_deref().map(str::len),
        Some(64)
    );
}

#[test]
fn default_manifest_registers_striatum() {
    assert_eq!(DEFAULT_MODULE_ID, "striatum");
    let printed: serde_json::Value =
        serde_json::from_str(&printed_manifest_json(DEFAULT_MODULE_ID).unwrap()).unwrap();
    assert_eq!(printed["manifest"]["module_id"], "striatum");
}

#[test]
fn manifest_publishes_the_display_name_and_project_name() {
    let printed: serde_json::Value =
        serde_json::from_str(&printed_manifest_json(DEFAULT_MODULE_ID).unwrap()).unwrap();
    assert_eq!(printed["manifest"]["display_name"], "AI Model Routing");
    assert_eq!(printed["manifest"]["module_name"], "Striatum");
}

/// The vault skips an entry that it can't read, without telling anybody.
#[test]
fn manifest_declares_to_the_vault_what_setup_grants() {
    let manifest = serde_json::to_value(manifest(DEFAULT_MODULE_ID)).unwrap();
    assert_eq!(
        manifest["provider_declarations"]["claustrum"],
        serde_json::json!({"v": 1, "grants": [
            {"category": "llm-provider", "operation": "list"},
            {"category": "llm-gateway", "operation": "list"},
            {"category": "media-provider", "operation": "list"},
        ]})
    );
}

#[test]
fn manifest_declares_the_phone_operations_connected_devices_supplied() {
    // Connected Devices' file for routing: these declarations replace hand
    // grants, so a paired phone running a release build can use the picker and
    // dictation unprompted.
    let mut supplied: serde_json::Value = serde_json::from_str(include_str!(
        "../../fixtures/callosum-phone-declarations-1205/striatum.json"
    ))
    .unwrap();
    let head_choices = supplied["provider_declarations"]["callosum"]["phone_operations"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|operation| operation["name"] == ROUTE_HEAD_CHOICES_OP)
        .expect("route.head_choices in the supplied declaration");
    assert_eq!(head_choices["audience"], serde_json::json!(["phone"]));
    head_choices["audience"] = serde_json::json!(["app", "phone"]);
    // Routing also declares the desktop's account list, for paired apps only.
    supplied["provider_declarations"]["callosum"]["phone_operations"]
        .as_array_mut()
        .unwrap()
        .insert(
            1,
            serde_json::json!({"surface":"management","name":ROUTE_ACCOUNT_CHOICES_OP,"audience":["app"]}),
        );
    let manifest = serde_json::to_value(manifest(DEFAULT_MODULE_ID)).unwrap();
    // The person reads a title and a description for each operation; the
    // permissions themselves are the supplied ones.
    let mut permissions = manifest["provider_declarations"].clone();
    for operation in permissions["callosum"]["phone_operations"]
        .as_array_mut()
        .unwrap()
    {
        for (text, limit) in [("title", 60), ("description", 120)] {
            let shown = operation.as_object_mut().unwrap().remove(text);
            assert!(
                shown
                    .as_ref()
                    .and_then(|text| text.as_str())
                    .is_some_and(|text| { !text.is_empty() && text.chars().count() <= limit }),
                "{text} of {operation}"
            );
        }
    }
    assert_eq!(
        permissions["callosum"],
        supplied["provider_declarations"]["callosum"]
    );
    assert_eq!(
        manifest["hosts_third_party_code"],
        supplied["hosts_third_party_code"]
    );
    // The daemon refuses HELLO when these declarations break its bounds.
    subc_protocol::provider_declarations::validate_hello_provider_declarations(
        &serde_json::json!({ "manifest": manifest }),
    )
    .unwrap();
    // A declared name routing doesn't serve would open nothing for a paired device.
    let served = served_operations()
        .into_iter()
        .map(|operation| operation.name)
        .collect::<std::collections::HashSet<_>>();
    for operation in manifest["provider_declarations"]["callosum"]["phone_operations"]
        .as_array()
        .unwrap()
    {
        assert!(
            served.contains(operation["name"].as_str().unwrap()),
            "{operation}"
        );
    }
}

#[test]
fn print_manifest_carries_the_whole_manifest_and_the_operation_kinds() {
    let printed: serde_json::Value =
        serde_json::from_str(&printed_manifest_json("print-manifest-test").unwrap()).unwrap();
    let object = printed.as_object().expect("printed manifest is an object");
    assert_eq!(
        object.keys().map(String::as_str).collect::<Vec<_>>(),
        vec!["manifest", "operation_kinds"]
    );

    // The whole manifest HELLO declares, so the deploy script can read the
    // installed build commit at manifest.provenance.build_git_sha.
    let printed_manifest = &printed["manifest"];
    assert_eq!(
        printed_manifest,
        &serde_json::to_value(manifest("print-manifest-test")).unwrap()
    );
    assert_eq!(printed_manifest["module_id"], "print-manifest-test");
    let provenance = &printed_manifest["provenance"];
    assert_eq!(
        provenance["wire_crate_version"],
        subc_protocol::SUBC_PROTOCOL_CRATE_VERSION
    );
    if env!("PREFRONTAL_BUILD_GIT_SHA") == "unknown" {
        assert!(provenance["build_git_sha"].is_null());
        assert_eq!(provenance["build_git_sha_absence_reason"], "never_derived");
    } else if env!("PREFRONTAL_BUILD_GIT_DIRTY") == "true" {
        assert!(provenance["build_git_sha"].is_null());
        assert_eq!(provenance["build_git_sha_absence_reason"], "declined_dirty");
    } else {
        assert_eq!(
            provenance["build_git_sha"],
            env!("PREFRONTAL_BUILD_GIT_SHA")
        );
    }
    assert_eq!(
        provenance["build_lock_digest"].as_str().map(str::len),
        Some(64)
    );

    // The op-kinds generator reads this list: every served operation once,
    // sorted by name, as exactly { name, kind }.
    let kinds = printed["operation_kinds"]
        .as_array()
        .expect("operation kinds printed");
    let names = kinds
        .iter()
        .map(|operation| operation["name"].as_str().unwrap().to_owned())
        .collect::<Vec<_>>();
    let mut expected = served_operations()
        .into_iter()
        .map(|operation| operation.name)
        .collect::<Vec<_>>();
    expected.sort();
    assert_eq!(names, expected);
    let route_select = kinds
        .iter()
        .find(|operation| operation["name"] == ROUTE_SELECT_OP)
        .expect("route.select printed");
    assert_eq!(
        route_select,
        &serde_json::json!({ "name": ROUTE_SELECT_OP, "kind": "mutate" })
    );
    // Paired apps only send operations declared as queries.
    let head_choices = kinds
        .iter()
        .find(|operation| operation["name"] == ROUTE_HEAD_CHOICES_OP)
        .expect("route.head_choices printed");
    assert_eq!(
        head_choices,
        &serde_json::json!({ "name": ROUTE_HEAD_CHOICES_OP, "kind": "query" })
    );
}

#[test]
fn manifest_exposes_explain_as_a_query() {
    let manifest = manifest(DEFAULT_MODULE_ID);
    let operations = manifest
        .provides
        .iter()
        .find_map(|role| match role {
            ProviderRole::ManagementSurface { operations, .. } => Some(operations),
            _ => None,
        })
        .unwrap();
    assert!(operations.iter().any(|operation| {
        operation.name == ROUTE_EXPLAIN_OP && operation.kind == ManagementOperationKind::Query
    }));
}

#[tokio::test]
async fn removed_routing_available_models_text_is_unknown_method() {
    let rig = Rig::new("removed-available-models-wire");
    let store = Arc::new(rig.open_store());
    for params in [
        json!({"availableModels":["wireco/model"],"include":"all"}),
        json!({}),
        json!({"limit":"invalid"}),
        serde_json::Value::Null,
    ] {
        let response = run_route_wire_request(
            &store,
            json!({"method":"routing.available_models_text","params":params}),
        )
        .await;
        assert_eq!(response.header.ty, FrameType::Error, "{params}");
        let body: serde_json::Value = serde_json::from_slice(&response.body).unwrap();
        assert_eq!(body["code"], "unknown_method", "{params}: {body}");
    }
    assert!(!handles("routing.available_models_text"));
    assert!(served_operations()
        .iter()
        .all(|operation| operation.name != "routing.available_models_text"));
    assert!(manifest(DEFAULT_MODULE_ID).provides.iter().all(|role| {
        match role {
            ProviderRole::ManagementSurface { operations, .. } => operations
                .iter()
                .all(|operation| operation.name != "routing.available_models_text"),
            _ => true,
        }
    }));
}

#[tokio::test]
async fn removed_operations_are_unknown_methods() {
    let rig = Rig::new("removed-operations-wire");
    let store = Arc::new(rig.open_store());
    let operations = served_operations();
    for method in [
        "route.resolve_model",
        "route.model_capabilities",
        "route.agent_model_requirements",
        "route.quota_status",
        "route.account_quota_status",
        "route.model_upsert",
        "route.model_fact",
        "route.model_facts",
        "route.resolve_policy",
        "route.list_unscored",
        "route.list_canonical_gaps",
        "route.cooldown_status",
        "route.clear_failure_backoff",
        "route.decisions_list",
        "route.pool_acquire",
        "route.pool_renew",
        "route.pool_release",
        "route.pool_wall",
    ] {
        assert!(!handles(method), "{method}");
        assert!(operations.iter().all(|op| op.name != method), "{method}");
        for request in [
            json!({"method":method}),
            json!({"method":method,"params":null}),
            json!({"method":method,"params":{"action":"pipeline","providerID":"wireco","modelID":"model"}}),
        ] {
            let response = run_route_wire_request(&store, request).await;
            assert_eq!(response.header.ty, FrameType::Error, "{method}");
            let body: serde_json::Value = serde_json::from_slice(&response.body).unwrap();
            assert_eq!(body["code"], "unknown_method", "{method}: {body}");
            assert_eq!(body["message"], format!("unknown method '{method}'"));
        }
    }
}

#[test]
fn census_gated_routing_operations_remain_registered() {
    // Without a fleet-wide fourteen-day zero-call window and an empty
    // caller census, these methods and their legacy shapes must stay.
    let operations = served_operations();
    for method in [
        ROUTE_SET_DECISION_OUTCOME_OP,
        ROUTE_RECORD_USAGE_OP,
        ROUTE_RECORD_COOLDOWN_OP,
        ROUTE_SELECT_OP,
        ROUTE_SELECT_PANEL_OP,
        ROUTE_EXPLAIN_OP,
        account_selection::ACCOUNT_FOR_OP,
        account_selection::ACCOUNT_OBSERVE_OP,
        account_selection::ACCOUNT_STATUS_OP,
    ] {
        assert!(handles(method), "{method}");
        assert!(operations.iter().any(|op| op.name == method), "{method}");
    }
}

#[test]
fn account_status_is_registered_as_a_query() {
    let operations = served_operations();
    let operation = operations
        .iter()
        .find(|operation| operation.name == account_selection::ACCOUNT_STATUS_OP)
        .expect("account status must be registered");
    assert_eq!(operation.kind, ManagementOperationKind::Query);
    assert!(account_selection::handles(&operation.name));
    assert!(handles(&operation.name));
}

#[test]
fn handles_covers_every_manifest_operation() {
    let operations = manifest(DEFAULT_MODULE_ID)
        .provides
        .iter()
        .find_map(|role| match role {
            ProviderRole::ManagementSurface { operations, .. } => Some(operations.clone()),
            _ => None,
        })
        .expect("routing module must expose a management surface");
    for operation in &operations {
        assert!(
            handles(&operation.name),
            "manifest op {} missing from handles allowlist",
            operation.name
        );
    }
    assert!(!handles("route.list_inferred"));
    assert!(operations
        .iter()
        .all(|operation| operation.name != "route.list_inferred"));
    assert!(handles(ROUTE_CATALOG_TARGETS_OP));
    assert!(!handles("route.unknown"));
}
