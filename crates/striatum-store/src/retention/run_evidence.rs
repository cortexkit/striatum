//! Pruning clocks for evidence that is scoped to a runner's run, not to the
//! admission that recorded it.

use crate::account_selection::run_evidence::{
    HAS_BILLING_MARKER, SIGNED_OUT_FENCE, SIGNED_OUT_RUN,
};

const CLOSE_STATES: &str = "('finished','released')";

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

// Require a bound report. When it omits the run or credential, use the
// admission's values as the startup loader does. A marker that did not block
// the credential for all runs cannot stand in for the report that did.
pub(super) fn uncovered_billing_report(a: &str) -> String {
    let run_type = format!("json_type({OBS_BODY},'$.run_id')");
    let credential_type = format!("json_type({OBS_BODY},'$.credential_id')");
    let credential =
        format!("COALESCE(json_extract({OBS_BODY},'$.credential_id'), {a}.credential_id)");
    let question = "CASE WHEN json_valid(cover.request_json) THEN cover.request_json END";
    let marked_key = format!("json_extract({question},'$.routing_billing.credential_id')");
    format!(
        "o.kind='credential_refused' AND o.bound=1 AND o.admission_id IS NOT NULL
         AND {a}.state='started' AND {a}.run_id IS NOT NULL
         AND json_extract({OBS_BODY},'$.provider_code')='billing_exhausted'
         AND (COALESCE({run_type},'null')='null' OR
              ({run_type}='text' AND json_extract({OBS_BODY},'$.run_id')={a}.run_id))
         AND COALESCE({credential_type},'null') IN ('null','text')
         AND NOT EXISTS (SELECT 1 FROM account_continue cover INDEXED BY account_continue_by_admission
              WHERE cover.principal={a}.principal AND cover.admission_id={a}.admission_id
                AND cover.run_id={a}.run_id
                AND json_type({question},'$.routing_billing.block_written')='true'
                AND json_type({question},'$.routing_billing.credential_id')='text'
                AND {marked_key}<>'' AND {marked_key}={credential}
                AND json_type({question},'$.run_id')='text'
                AND json_extract({question},'$.run_id')=cover.run_id
                AND json_type({question},'$.admission_id')='text'
                AND json_extract({question},'$.admission_id')=cover.admission_id
                AND json_extract({question},'$.exhausted.limit_window')='billing_exhausted'
                AND json_type({question},'$.exhausted.account')='text'
                AND json_extract({question},'$.exhausted.account')<>''
                AND json_type({question},'$.exhausted.credential_id')='text'
                AND json_extract({question},'$.exhausted.credential_id')={marked_key})"
    )
}

pub(super) fn started_admission_keeps_evidence(a: &str) -> String {
    let marker = run_has_marker(a);
    let sign_in = run_has_trusted_signed_out(a);
    let report = uncovered_billing_report(a);
    format!("({a}.state='started' AND {a}.run_id IS NOT NULL AND
             ({marker} OR {sign_in} OR EXISTS (
                SELECT 1 FROM account_observation o INDEXED BY account_observation_by_admission
                WHERE o.principal={a}.principal AND o.admission_id={a}.admission_id AND {report})))")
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
