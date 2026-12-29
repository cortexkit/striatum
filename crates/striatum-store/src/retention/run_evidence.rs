//! Pruning clocks for evidence that is scoped to a runner's run, not to the
//! admission that recorded it.

use crate::account_selection::run_evidence::{
    CLOSE_STATES, HAS_BILLING_MARKER, SIGNED_OUT_FENCE, SIGNED_OUT_RUN,
};

fn close_time(a: &str) -> String {
    format!("MAX(COALESCE({a}.finished_at,0), COALESCE({a}.released_at,0))")
}

fn has_started_run(principal: &str, run: &str) -> String {
    format!(
        "EXISTS (SELECT 1 FROM account_admission live
                  WHERE live.state='started' AND live.principal={principal} AND live.run_id={run})"
    )
}

pub(super) fn run_keeps_evidence(principal: &str, run: &str) -> String {
    let started = has_started_run(principal, run);
    let closed = close_time("closed");
    format!(
        "({started} OR EXISTS (
         SELECT 1 FROM account_admission closed
         WHERE closed.principal={principal} AND closed.run_id={run} AND closed.run_id IS NOT NULL
           AND closed.state IN {CLOSE_STATES} AND {closed} >= ?1))"
    )
}

fn run_has_marker(a: &str) -> String {
    format!("EXISTS (SELECT 1 FROM account_continue billing INDEXED BY account_continue_billing_by_run
              WHERE billing.principal={a}.principal AND billing.run_id={a}.run_id AND {HAS_BILLING_MARKER})")
}

const OBS_BODY: &str = "CASE WHEN json_valid(o.observation_json) THEN o.observation_json END";

fn run_has_trusted_signed_out(a: &str) -> String {
    let trusted = trusted_signed_out();
    // Both sides are already text. Remove the column's affinity so SQLite
    // can seek by the untyped JSON expression as well as by principal.
    format!("EXISTS (SELECT 1 FROM account_observation o INDEXED BY account_observation_signed_out_by_run
              WHERE o.principal={a}.principal AND ({SIGNED_OUT_RUN})=+{a}.run_id
                AND {trusted})")
}

pub(super) fn trusted_signed_out() -> String {
    format!(
        "o.kind='signed_out' AND o.bound=1 AND o.admission_id IS NOT NULL
             AND json_type({OBS_BODY},'$.run_id')='text'
             AND json_type({OBS_BODY},'$.exhausted.credential_id')='text'
             AND {SIGNED_OUT_FENCE}"
    )
}

fn marker_question(m: &str) -> String {
    format!("CASE WHEN json_valid({m}.request_json) THEN {m}.request_json END")
}

fn marker_credential(m: &str) -> String {
    let question = marker_question(m);
    format!("json_extract({question},'$.routing_billing.credential_id')")
}

fn same_marker_source(m: &str, a: &str) -> String {
    format!("{m}.principal={a}.principal AND {m}.admission_id={a}.admission_id AND {m}.run_id={a}.run_id")
}

fn validated_billing_marker(m: &str, block_written: &str) -> String {
    let question = marker_question(m);
    let marked_key = marker_credential(m);
    format!(
        "json_type({question},'$.routing_billing.block_written')='{block_written}'
                AND json_type({question},'$.routing_billing.credential_id')='text'
                AND {marked_key}<>''
                AND json_type({question},'$.run_id')='text'
                AND json_extract({question},'$.run_id')={m}.run_id
                AND json_type({question},'$.admission_id')='text'
                AND json_extract({question},'$.admission_id')={m}.admission_id
                AND json_extract({question},'$.exhausted.limit_window')='billing_exhausted'
                AND json_type({question},'$.exhausted.account')='text'
                AND json_extract({question},'$.exhausted.account')<>''
                AND json_type({question},'$.exhausted.credential_id')='text'
                AND json_extract({question},'$.exhausted.credential_id')={marked_key}"
    )
}

fn exact_billing_marker(a: &str, credential: &str, block_written: &str) -> String {
    let source = same_marker_source("m", a);
    let marker = validated_billing_marker("m", block_written);
    let marked_key = marker_credential("m");
    format!(
        "EXISTS (SELECT 1 FROM account_continue m INDEXED BY account_continue_by_admission
                 WHERE {source} AND {marker} AND {marked_key}={credential})"
    )
}

// After a late start, the loader could otherwise recover a refusal through the
// surviving exclusion-only marker that the live index discarded as covered.
pub(super) fn billing_marker_covers_exclusion(a: &str) -> String {
    let block = validated_billing_marker(a, "true");
    let exclusion = exact_billing_marker(a, &marker_credential(a), "false");
    format!("CASE WHEN {block} THEN {exclusion} ELSE 0 END")
}

// Keep a source admission available to bind the first delayed report. The
// marker can name a successor credential, not just the source's original key.
fn closed_admission_can_bind_billing_report(a: &str) -> String {
    let source = same_marker_source("excluded", a);
    let excluded = validated_billing_marker("excluded", "false");
    let credential = marker_credential("excluded");
    let covered = exact_billing_marker(a, &credential, "true");
    format!(
        "EXISTS (SELECT 1 FROM account_continue excluded INDEXED BY account_continue_by_admission
                 WHERE {source} AND {excluded} AND NOT {covered})"
    )
}

// Require a bound report. When it omits the run or credential, use the
// admission's values as the startup loader does. A marker that did not block
// the credential for all runs cannot stand in for the report that did.
fn uncovered_billing_report(a: &str, closed: bool) -> String {
    let run_type = format!("json_type({OBS_BODY},'$.run_id')");
    let credential_type = format!("json_type({OBS_BODY},'$.credential_id')");
    let credential =
        format!("COALESCE(json_extract({OBS_BODY},'$.credential_id'), {a}.credential_id)");
    let covered = exact_billing_marker(a, &credential, "true");
    let closed_marker = if closed {
        format!("AND {}", exact_billing_marker(a, &credential, "false"))
    } else {
        String::new()
    };
    format!(
        "o.kind='credential_refused' AND o.bound=1 AND o.admission_id IS NOT NULL
         AND json_extract({OBS_BODY},'$.provider_code')='billing_exhausted'
         AND (COALESCE({run_type},'null')='null' OR
              ({run_type}='text' AND json_extract({OBS_BODY},'$.run_id')={a}.run_id))
         AND COALESCE({credential_type},'null') IN ('null','text')
         {closed_marker} AND NOT {covered}"
    )
}

fn closed_admission_has_started_sibling(a: &str) -> String {
    let started = has_started_run(&format!("{a}.principal"), &format!("{a}.run_id"));
    format!("{a}.state IN {CLOSE_STATES} AND {a}.started_at IS NOT NULL AND {started}")
}

pub(super) fn admission_keeps_billing_observation(a: &str) -> String {
    let closed = closed_admission_has_started_sibling(a);
    let started_report = uncovered_billing_report(a, false);
    let closed_report = uncovered_billing_report(a, true);
    format!(
        "{a}.run_id IS NOT NULL AND (({a}.state='started' AND {started_report})
                 OR ({closed} AND {closed_report}))"
    )
}

pub(super) fn admission_keeps_open_evidence(a: &str) -> String {
    let marker = run_has_marker(a);
    let sign_in = run_has_trusted_signed_out(a);
    let closed = closed_admission_has_started_sibling(a);
    let can_bind = closed_admission_can_bind_billing_report(a);
    let started_report = format!(
        "EXISTS (SELECT 1 FROM account_observation o INDEXED BY account_observation_by_admission
         WHERE o.principal={a}.principal AND o.admission_id={a}.admission_id AND {})",
        uncovered_billing_report(a, false)
    );
    format!(
        "({a}.run_id IS NOT NULL AND
             (({a}.state='started' AND ({marker} OR {sign_in} OR {started_report}))
              OR ({closed} AND {can_bind})))"
    )
}

// Admission history can have a shorter window than either evidence log. Keep
// just the last close as their clock, even when the last admission did not
// record the evidence itself. The evidence looks at the close time, not at
// whether this row exists, so it remains eligible for deletion.
pub(super) fn admission_is_close_clock(a: &str) -> String {
    let clock = close_time(a);
    let newer = close_time("newer");
    let started = has_started_run(&format!("{a}.principal"), &format!("{a}.run_id"));
    let marker = run_has_marker(a);
    let sign_in = run_has_trusted_signed_out(a);
    format!("({a}.state IN {CLOSE_STATES} AND {a}.run_id IS NOT NULL
              AND ({a}.finished_at IS NOT NULL OR {a}.released_at IS NOT NULL)
              AND ({marker} OR {sign_in}) AND NOT {started}
              AND NOT EXISTS (SELECT 1 FROM account_admission newer INDEXED BY account_admission_by_run
                WHERE newer.principal={a}.principal AND newer.run_id={a}.run_id AND newer.run_id IS NOT NULL
                  AND newer.state IN {CLOSE_STATES}
                  AND (newer.finished_at IS NOT NULL OR newer.released_at IS NOT NULL)
                  AND ({newer}, newer.rowid)>({clock}, {a}.rowid)))")
}
