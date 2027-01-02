use std::collections::BTreeSet;
use std::fs::OpenOptions;
use std::io::Write;
use std::process::Command;
use std::sync::Mutex;

use cortexkit_causes::{Cause, CauseList, Causes};
use cortexkit_test_support::ScratchDir;
use serde_json::Value;

use super::published_json;

const CAPTURE_PATH: &str = "STRIATUM_TEST_CAUSE_CAPTURE";

pub(crate) fn capturing() -> bool {
    std::env::var_os(CAPTURE_PATH).is_some()
}

pub(crate) fn record_reply(bytes: &[u8]) {
    if capturing() {
        record_document(&serde_json::from_slice(bytes).expect("JSON response from fixture"));
    }
}

pub(crate) fn record_document(reply: &Value) {
    let Some(path) = std::env::var_os(CAPTURE_PATH) else {
        return;
    };
    let arrays = [
        reply.get("causes"),
        reply.pointer("/detail/causes"),
        reply.pointer("/result/causes"),
        reply.pointer("/result/detail/causes"),
    ];
    if matches!(
        reply["code"].as_str(),
        Some("invalid_request" | "invalid_params")
    ) {
        assert!(arrays.iter().all(Option::is_none), "{reply}");
    }
    let findings = reply
        .get("findings")
        .or_else(|| reply.pointer("/result/findings"))
        .and_then(Value::as_array)
        .into_iter()
        .flatten();
    for array in arrays
        .into_iter()
        .flatten()
        .chain(findings.filter_map(|f| f.get("causes")))
    {
        let entries = array.as_array().expect("causes must be an array");
        assert!(!entries.is_empty(), "{reply}");
        let encoded = serde_json::to_string(array).unwrap();
        let typed: Causes = serde_json::from_str(&encoded).expect("valid nonempty causes");
        assert_eq!(typed.iter().count(), entries.len(), "{array}");
        assert!(encoded.len() <= super::MAX_ENCODED_CAUSE_BYTES, "{array}");

        // Keep only the cause array, not the surrounding request or reply.
        static APPEND: Mutex<()> = Mutex::new(());
        let _append = APPEND.lock().unwrap();
        let mut file = OpenOptions::new().append(true).open(&path).unwrap();
        writeln!(file, "{encoded}").unwrap();
    }
}

// Reuse the fixtures that already pin the old answers and exact cause arrays.
// Run them in a dedicated process so an ordinary test run cannot contribute to
// this census, and a second invocation cannot reuse an earlier capture.
const FIXTURES: &[&str] = &[
    // Startup, catalog, and shared storage errors.
    "a_request_keeps_its_deadline_through_every_step_of_the_start",
    "startup_settings_wait_and_two_problems_keep_distinct_remedies",
    "a_malformed_account_request_during_startup_keeps_the_old_reply",
    "a_withdrawn_or_unreadable_file_refuses_every_choice_and_price",
    "a_different_id_refuses_every_choice_and_wakes_the_refresh",
    "a_pending_first_release_ignores_an_older_stored_copy",
    "no_file_and_no_answer_is_not_ready",
    "cold_start_v1_never_claims_auth_is_required_before_a_listing",
    "startup_without_active_accounts_reports_confirmed_missing_logins",
    "a_selection_uses_the_old_retry_for_a_stale_login_listing",
    "selection_waits_for_the_first_prices",
    "legacy_store_error_extends_only_a_proven_sqlite_fault",
    "identical_storage_text_is_not_evidence_of_a_sqlite_fault",
    // Selection takes its causes from the same evidence as the old answer.
    "selection_compatibility",
    "login_condition_refuses_a_pin_with_no_unmarked_login",
    "mixed_login_conditions_do_not_claim_one_remedy",
    "walled_many_provider_refusals_keep_their_exact_bytes",
    "a_refusal_builds_one_recovery_view_for_all_its_walled_routes",
    "an_all_walled_refusal_checks_one_walled_route_to_name_the_account_block",
    "task_profiles_use_the_recorded_workload_and_effective_iq_without_store_reads",
    "below_bar_policy_is_shared_by_select_and_what_if_and_bypassed_by_pins",
    "one_answer_opens_the_jobs_and_the_other_closes_the_question",
    "paid_alone_does_not_explain_a_missing_requirement",
    "unsuitable_paid_alternative_does_not_change_the_proved_remedy",
    "media_entry_uses_closed_media_requirements_and_missing_video_facts",
    "media_entry_keeps_legacy_engine_wire_cost_and_no_engine_refusal",
    "bound_model_retired_report_stops_placing_the_route",
    "settings_ladder_unpublished_variant_refuses_like_an_explicit_pin",
    "project_provider_frames_match_the_desktop_samples",
    // Account failures, open and scalar continuations, and replays.
    "long_account_advice_is_complete_even_without_opt_in",
    "conflicts_keep_the_legacy_error_and_admission_replays",
    "continuation_with_a_scalar_detail_and_its_replay_stay_exact",
    "no_login_and_invalid_input_are_different_refusals",
    "both_withheld_categories_keep_their_own_permission_entry",
    "capacity_wait_is_not_a_saved_reset",
    "waiting_for_saved_reset_uses_the_old_no_route_retry",
    "reserved_quota_keeps_the_capped_retry",
    "full_week_and_family_keep_the_old_reserve_limited_reply",
    "exhausted_quota_distinguishes_provider_reset_from_recheck",
    "short_hold_keeps_the_allocator_retry",
    "quota_unknown",
    "exhausted_key_names_credit",
    "continuation_with_reported_quota_keeps_its_window_and_retry",
    "unscoped_caller_is_not_authorized",
    "fenced_class_is_exhausted_until_its_probe_window_on_both_entrypoints",
    "stable_refusal_live_disjoint_candidates_name_actual_eligible_keys",
    "stable_refusal_bound_tier_loss_is_unservable",
    "provider_level_admission_refuses_unavailable_exact_tiers_without_downgrade",
    "failed_describe_fast_admission_is_timed_transient_without_tier_downgrade",
    "continuation_declared_unservable_preparation_refuses_for_every_reason",
    // Bound spending reader combinations, the strict-placement outcomes, and picker.
    "spending_legacy_refusals_and_holds_keep_their_full_wire_shape",
    "held_amount_and_spending_cause_follow_independent_readers_even_on_replay",
    "replay_keeps_zero_distinct_from_an_older_row_with_no_breakdown",
    "unavailable_totals_do_not_claim_that_a_limit_was_reached",
    "only_a_confirmed_spending_limit_names_a_future_period",
    "a_mismatch_ends_an_admission_and_leaves_the_earlier_placement_alone",
    "a_mismatch_ends_a_move_for_good",
    "a_move_without_a_hold_waits_until_tracker_and_runner_are_updated",
    "picker_replies_keep_their_full_legacy_shape",
    "serving_bytes_match_empty_picker_vectors",
    // Channel-zero health frames and the doctor check document before reader gating.
    "a_person_hears_what_the_start_waits_for",
    "mixed_fault_health_reply_carries_every_cause_in_priority_then_insertion_order",
    "catalog_health_causes_use_the_same_verdict_as_requests",
    "login_health_distinguishes_unreadable_missing_and_stale_lists",
    "unreadable_entries_are_not_proof_that_the_person_needs_to_sign_in",
    "live_diagnostics_group_active_unmapped_logins_as_info",
    "usage_health_causes_distinguish_a_failed_refresh_from_stale_readings",
    "a_state_that_only_a_restart_ends_says_so",
    "health_relays_the_shared_cause_of_the_latest_typed_write_failure",
    "settings_invalid_reports_only_path_and_validation_kind",
    "a_settings_path_that_cannot_be_read_has_an_access_cause",
    "reports_newer_schema_for_each_migration_namespace",
    "an_old_journal_beside_a_restored_database_is_told_from_an_interrupted_write",
    "full_check_reports_damage_to_either_database",
    "a_history_file_that_a_start_cannot_judge_is_an_error",
    "a_check_marker_is_not_a_promise_of_history_replacement",
    "an_old_history_copy_does_not_prove_a_replacement_started",
];

fn fixture_names(bin: &std::path::Path) -> Vec<String> {
    let output = Command::new(bin)
        .args(["--list", "--format", "terse"])
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let listing = String::from_utf8(output.stdout).unwrap();
    let tests: Vec<_> = listing
        .lines()
        .filter_map(|line| line.strip_suffix(": test"))
        .collect();
    FIXTURES
        .iter()
        .map(|fixture| {
            let matches: Vec<_> = tests
                .iter()
                .copied()
                .filter(|name| name.rsplit("::").next() == Some(*fixture))
                .collect();
            let [name] = matches.as_slice() else {
                panic!("expected one fixture named {fixture}, found {matches:?}");
            };
            (*name).to_owned()
        })
        .collect()
}

fn observed_local_codes(capture: &str, list: &CauseList) -> BTreeSet<String> {
    let store =
        CauseList::parse(striatum_store::SqliteRouteStateStore::shared_causes_json_for_test())
            .unwrap();
    let doctor = cortexkit_doctor::causes::LIST.to_list();
    let mut observed = BTreeSet::new();
    for array in capture.lines() {
        let entries: Vec<Value> = serde_json::from_str(array).unwrap();
        for entry in entries {
            let cause: Cause = serde_json::from_value(entry.clone()).unwrap();
            cause.check().unwrap();
            assert_eq!(serde_json::to_value(&cause).unwrap(), entry);
            match cause.module.as_deref().unwrap_or(&list.owner) {
                "striatum" => {
                    assert!(entry.get("started").is_none(), "{entry}");
                    list.allows(&cause).unwrap();
                    observed.insert(cause.code);
                }
                "cortexkit-store" => store.allows(&cause).unwrap(),
                "cortexkit-doctor" => doctor.allows(&cause).unwrap(),
                owner => panic!("no owner list checked for {owner}: {entry}"),
            }
        }
    }
    observed
}

#[test]
fn active_cli_definitions_match_the_wire_census() {
    let cli = published_json().unwrap();
    let list = CauseList::parse(&cli).unwrap();
    list.check().unwrap();
    assert_eq!(cli, list.to_json());

    let scratch = ScratchDir::new("striatum-cause-census");
    let capture = scratch.join("captured-causes.jsonl");
    std::fs::File::create_new(&capture).unwrap();
    let bin = crate::test_exe::current_test_exe().unwrap();
    let fixtures = fixture_names(&bin);
    let output = Command::new(bin)
        .args(["--exact", "--test-threads=1"])
        .args(&fixtures)
        .env(CAPTURE_PATH, &capture)
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stdout}\n{stderr}");
    let summary = format!("{} passed; 0 failed; 0 ignored", fixtures.len());
    assert!(stdout.contains(&summary), "{stdout}\n{stderr}");

    let observed = observed_local_codes(&std::fs::read_to_string(capture).unwrap(), &list);
    let active: BTreeSet<_> = list
        .causes
        .into_iter()
        .filter(|entry| !entry.retired)
        .map(|entry| entry.code)
        .collect();
    assert_eq!(
        observed,
        active,
        "not observed: {:?}; not active: {:?}",
        active.difference(&observed).collect::<Vec<_>>(),
        observed.difference(&active).collect::<Vec<_>>(),
    );
    println!(
        "{} fixtures emitted all {} active striatum codes",
        fixtures.len(),
        observed.len()
    );
}
