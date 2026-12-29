use super::super::conformance_tests::budget_tests::{running_owner, Provider};
use super::other_key_original::START;
use super::*;
use serde::Deserialize;
use serde_json::value::RawValue;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};

const PROVIDER: &str = "fixture";
const MODEL: &str = "fixture-model";
const FIRST: &str = "fixture-credential";
const SECOND: &str = "second-reference";

const README: &[u8] = include_bytes!("../../fixtures/colliculus-other-key-v1/README.md");
const SUMS: &str = include_str!("../../fixtures/colliculus-other-key-v1/SHA256SUMS");
const RECORDINGS: [(&str, &[u8], &str); 2] = [
    (
        "changed_key.json",
        include_bytes!("../../fixtures/colliculus-other-key-v1/changed_key.json"),
        SECOND,
    ),
    (
        "no_key_left.json",
        include_bytes!("../../fixtures/colliculus-other-key-v1/no_key_left.json"),
        FIRST,
    ),
];

#[test]
fn imported_other_key_recordings_match_the_published_sums() {
    assert_eq!(
        format!("{:x}", Sha256::digest(SUMS)),
        "f9e6f2793a9a06244922d46caf8af216febc5f68f0cd3a3714fdd9fe630101b9"
    );
    let sums = std::iter::once(("README.md", README))
        .chain(RECORDINGS.map(|(name, bytes, _)| (name, bytes)))
        .map(|(name, bytes)| format!("{:x}  {name}\n", Sha256::digest(bytes)))
        .collect::<String>();
    assert_eq!(sums, SUMS);
}

#[derive(Deserialize)]
struct Exchange<'a> {
    #[serde(borrow)]
    request: &'a RawValue,
    answer: Value,
}

#[derive(Deserialize)]
struct RecordedRequest<'a> {
    method: &'a str,
    #[serde(borrow)]
    params: &'a RawValue,
}

fn replay_request<'a>(
    request: &'a RawValue,
    decision: &Value,
    last_pin: &Value,
) -> (&'a str, String) {
    let raw = request.get();
    let parts: RecordedRequest<'_> = serde_json::from_str(raw).unwrap();
    let fields: BTreeMap<&str, &RawValue> = serde_json::from_str(parts.params.get()).unwrap();
    let mut edits = Vec::new();
    for (field, old) in fields {
        let replacement = match field {
            "decision_id" => {
                assert_eq!(old.get(), "\"fixture-decision\"");
                decision.clone()
            }
            "expected_pin" => json!({
                "id": last_pin["id"].as_str().expect("renewal needs a previous grant"),
                "generation": last_pin["generation"].as_u64().unwrap(),
            }),
            "observed_at_ms" => json!(START + serde_json::from_str::<u64>(old.get()).unwrap()),
            _ => continue,
        };
        // RawValue borrows each value from the request body, so only these spans
        // need to be written again. All other bytes go to the handler unchanged.
        let start = old.get().as_ptr() as usize - raw.as_ptr() as usize;
        edits.push((start, old.get().len(), replacement.to_string()));
    }
    edits.sort_unstable_by_key(|(start, _, _)| *start);
    let mut output = raw.to_owned();
    for (start, len, replacement) in edits.into_iter().rev() {
        output.replace_range(start..start + len, &replacement);
    }
    (parts.method, output)
}

fn compare_answer(
    method: &str,
    params: &Value,
    mut recorded: Value,
    mut routing: Value,
) -> Result<(), String> {
    enum Difference {
        Varies,
        Exact(Option<Value>, Option<Value>),
    }
    use Difference::{Exact, Varies};
    let exact = |recorded, routing| Exact(Some(recorded), Some(routing));
    let grant = method == "route.account_for" && recorded.get("result").is_some();
    let alternate = grant && params.get("other_key").is_some();
    let renewal = grant && params["mode"] == "renew";
    let release = method == "route.account_release";
    let started = method == "route.account_observe" && params["kind"] == "admission_started";
    let finished = method == "route.account_observe" && params["kind"] == "run_finished";

    // Pin both sides of the fake's fixed differences. Only fixture-dependent
    // identities, deadlines and explanations can vary without an exact check.
    let differences = [
        (
            grant,
            "/result/account/account_id",
            Varies,
            "§9.1: allocator's account identity",
        ),
        (
            grant,
            "/result/pin/id",
            Varies,
            "§9.1: allocator's pin identity",
        ),
        (
            grant,
            "/result/pin/admission_valid_until_ms",
            Varies,
            "§9.1: admission deadline",
        ),
        (
            grant,
            "/result/pin/affinity_expires_at_ms",
            Varies,
            "§9.2: affinity lifetime",
        ),
        (
            grant,
            "/result/pin/lease_valid_until_ms",
            Varies,
            "§9.1: pin lease deadline",
        ),
        (
            grant,
            "/result/reason",
            Varies,
            "§9.1: decision identity and routing explanation",
        ),
        (
            started || finished,
            "/result/observation/id",
            Varies,
            "§9.2: router's observation identity, not the event idempotency key",
        ),
        (
            recorded.get("error").is_some(),
            "/error/message",
            Varies,
            "§9.1.5: refusal is identified by its code and detail",
        ),
        (
            grant,
            "/result/account/method",
            exact(json!("api_key"), json!("apikey")),
            "§1.3: API-key spelling follows the vault",
        ),
        (
            grant,
            "/result/admission/state",
            exact(json!("admitted"), json!("reserved")),
            "§9.1: admission.state is a router-chosen log string",
        ),
        (
            grant,
            "/result/limits",
            Exact(
                None,
                Some(
                    json!({"output_tokens": 32_000, "source": {"output_tokens": {"from": "fallback"}}}),
                ),
            ),
            "§9.1.2: a router declaring resolved_limits includes the resolved limits",
        ),
        (
            alternate || renewal,
            "/result/service_tier_chosen",
            Exact(None, Some(json!("standard"))),
            "§9.1: with no tier request, absence still means standard on a declaring router",
        ),
        (
            release,
            "/result/release/state",
            exact(json!("active"), json!("released")),
            "§9.1.5: release the unused admission; §9.2.1: return its state as the router knew it",
        ),
        (
            renewal,
            "/result/pin/generation",
            exact(json!(3), json!(2)),
            "§9.1: renew extends the shared pin's lease using its current id and generation",
        ),
        (
            started,
            "/result/observation/effects",
            exact(
                json!([]),
                json!([r#"{"effect":"admission_started","late":false}"#]),
            ),
            "§9.2: effects lists the changes made, in the router's own words",
        ),
        (
            finished,
            "/result/observation/effects",
            exact(
                json!([]),
                json!([
                    r#"{"effect":"admission_finished"}"#,
                    r#"{"effect":"lease_ended","lease_ended":true}"#
                ]),
            ),
            "§9.2: effects lists the changes made, in the router's own words",
        ),
    ];
    for (applies, path, difference, contract) in differences {
        if !applies {
            continue;
        }
        if let Exact(sample, live) = difference {
            if recorded.pointer(path) != sample.as_ref() || routing.pointer(path) != live.as_ref() {
                return Err(format!(
                    "{path} differs from its pinned values ({contract})"
                ));
            }
        }
        let (parent, field) = path.rsplit_once('/').unwrap();
        for answer in [&mut recorded, &mut routing] {
            if let Some(fields) = answer.pointer_mut(parent).and_then(Value::as_object_mut) {
                fields.remove(field);
            }
        }
    }
    if recorded != routing {
        return Err("answers differ outside the documented members".into());
    }
    Ok(())
}

fn final_affinity_and_slots(h: &Harness, now: u64) -> (Option<String>, usize) {
    use crate::account_state::InflightScope;
    use striatum_store::AccountCommandKind;

    let rows = h
        .store()
        .account_read(|tx| tx.load_admission_group())
        .unwrap()
        .admissions;
    crate::account_writer::execute(h.store(), AccountCommandKind::Maintenance, move |tx| {
        let Some(row) = rows.first().map(|scan| &scan.latest) else {
            return Ok((None, 0));
        };
        let affinity = tx
            .affinity(&row.principal, &row.conversation_hash, &row.provider)?
            .map(|pin| pin.credential_id);
        let accounts: BTreeSet<_> = rows.iter().map(|scan| &scan.latest.account_id).collect();
        let slots = accounts
            .into_iter()
            .map(|account| tx.inflight_count(PROVIDER, account, InflightScope::Account, now as i64))
            .sum();
        Ok((affinity, slots))
    })
    .unwrap()
}

#[tokio::test]
async fn colliculus_other_key_requests_replay_against_the_real_router() {
    let mut differences = Vec::new();
    for (name, bytes, expected_pin_key) in RECORDINGS {
        let _clock = crate::InjectedClock::set(START);
        let mut declaration = engine(MODEL, false);
        declaration["provider"] = json!(PROVIDER);
        let h = setup(vec![declaration]);
        h.set_credentials(media_credentials(
            [FIRST, SECOND]
                .into_iter()
                .map(|id| {
                    let mut row = key(id);
                    row.provider_ids = vec![PROVIDER.into()];
                    row
                })
                .collect(),
        ));
        let route = h.bind(reserved("colliculus"), None).await;
        let decision = selected(&route, &request()).await;
        assert_eq!(decision["engine"]["provider"], PROVIDER);
        assert_eq!(decision["engine"]["model"], MODEL);
        let tracker = Provider::register(&h, running_owner(), vec![]).await;
        tracker.wait_for_startup_status().await;

        let exchanges: Vec<Exchange<'_>> = serde_json::from_slice(bytes).unwrap();
        let mut last_pin = Value::Null;
        let mut now = START;
        for (i, exchange) in exchanges.into_iter().enumerate() {
            let (method, body) =
                replay_request(exchange.request, &decision["decision_id"], &last_pin);
            let request: Value = serde_json::from_str(&body).unwrap();
            let params = &request["params"];
            if let Some(at) = params["observed_at_ms"].as_u64() {
                now = at;
            } else if params["mode"] == "renew" {
                // In the recording the renewal follows a 30-second budget wait.
                now = START + 30_000;
            }
            let _at_step = crate::InjectedClock::set(now);
            let (frame, body) = route.call_raw_request(body.into_bytes()).await;
            let actual: Value = serde_json::from_slice(&body).unwrap();
            let actual = match frame {
                FrameType::Response => actual,
                FrameType::Error => json!({"error": actual}),
                _ => panic!("{name} step {}: {frame:?} {actual}", i + 1),
            };
            if let Err(mismatch) =
                compare_answer(method, params, exchange.answer.clone(), actual.clone())
            {
                differences.push(format!(
                    "{name} step {} {method}: {mismatch}\nrecorded {}; routing {actual}",
                    i + 1,
                    exchange.answer,
                ));
            }
            if let Some(pin) = actual.pointer("/result/pin") {
                last_pin = pin.clone();
            }
        }

        let (pin, slots) = final_affinity_and_slots(&h, now);
        if pin.as_deref() != Some(expected_pin_key) || slots != 0 {
            differences.push(format!(
                "{name} final state: expected key {expected_pin_key} and no held slots; routing key {pin:?}, held slots {slots}"
            ));
        }
        tracker.assert_only_startup_status();
    }
    assert!(differences.is_empty(), "{}", differences.join("\n"));
}
