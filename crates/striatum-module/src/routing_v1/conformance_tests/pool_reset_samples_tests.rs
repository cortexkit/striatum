use super::*;
use cortexkit_role_routing::pool_reset::PoolReset;
use cortexkit_role_routing::{account_continue::ContinueAnswer, errors::Refusal};
use sha2::{Digest, Sha256};
use std::path::Path;

const NOW: u64 = 1_800_000_000_000;
const MONDAY: u64 = 1_800_259_200_000;
const FRIDAY: u64 = 1_800_604_800_000;
const PROVIDER: &str = fixture::SUBSCRIPTION_PROVIDER;

#[derive(Clone, Copy)]
enum Block {
    Quota,
    Reserve,
}

impl Block {
    fn code(self) -> &'static str {
        match self {
            Self::Quota => "account_pool_exhausted",
            Self::Reserve => "account_pool_reserve_limited",
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Form {
    Initial,
    Hold,
    Caller,
}

fn subject() -> KitSubject {
    KitSubject {
        observe_blocks: Mutex::new(false),
        media: Mutex::new(Default::default()),
        harness: Mutex::new(Harness::new("pool-reset-samples")),
    }
}

async fn roster(subject: &KitSubject, sibling: bool) {
    let mut catalog = fixture::continue_catalog();
    catalog
        .accounts
        .retain(|a| a.account_id == "account-1" || (sibling && a.account_id == "account-2"));
    subject.configure_catalog(&catalog).await.unwrap();
    *crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap() = account_state(&catalog.accounts, false);
    subject.harness().edit_config(|config| {
        config["providers"][PROVIDER]["accounts"]["weekly_reserve_percent"] = json!(1);
    });
}

async fn result(route: &Route, method: &str, params: &Value) -> Value {
    let (frame, body) = route.call(method, params).await;
    assert_eq!(frame, FrameType::Response, "{method}: {body}");
    body["result"].clone()
}

async fn select(subject: &KitSubject) -> (Route, Value) {
    subject
        .configure_consumers(&fixture::consumers())
        .await
        .unwrap();
    let harness = subject.harness();
    let consumer = harness.bind(reserved(fixture::CONSUMER), None).await;
    let selected = result(
        &consumer,
        "route.select",
        &json!({"consumer":fixture::SUMMARY,
        "pin":fixture::HOLD_FIRST,"requirements":{"iq":50},"task_ref":"sample-task"}),
    )
    .await;
    let runner = harness
        .bind(
            reserved(selected["runner"]["module"].as_str().unwrap()),
            None,
        )
        .await;
    (runner, selected)
}

async fn admit(runner: &Route, selected: &Value) -> Value {
    let admitted = result(
        runner,
        "route.account_for",
        &json!({"provider":PROVIDER,
        "model":"model-c","decision_id":selected["decision_id"],"admission_id":"sample-start",
        "conversation_key":"sample-conversation","initial_input_bytes":65536}),
    )
    .await;
    assert_eq!(admitted["account"]["account_id"], "account-1", "{admitted}");
    result(
        runner,
        "route.account_observe",
        &json!({"event_id":"sample-started",
        "kind":"admission_started","admission_id":"sample-start","run_id":"sample-run"}),
    )
    .await;
    admitted
}

fn reserve_reading(account: &str, dated: bool) {
    let mut week = json!({"usedPercent":99.0,"windowMinutes":10080});
    if dated {
        week["resetsAt"] = json!(account_selection::rfc3339(MONDAY as i64));
    }
    let reading = json!({"result":[{
        "provider":QUOTA_SOURCE,"apiProvider":PROVIDER,"account":account,"source":"vault",
        "fetchedAt":account_selection::rfc3339(NOW as i64),"usage":{
            "primary":{"usedPercent":0,"windowMinutes":300},"secondary":week
        }
    }]});
    account_quota::apply_provider_reply(
        &mut crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap(),
        QUOTA_SOURCE,
        &serde_json::to_vec(&reading).unwrap(),
        NOW as i64,
    )
    .unwrap();
}

async fn initial_params(
    runner: &Route,
    selected: &Value,
    block: Block,
    dated: bool,
    form: Form,
) -> Value {
    match block {
        Block::Quota => {
            let admitted = admit(runner, selected).await;
            let mut observed = json!({"event_id":"sample-limit","kind":"account_limit_exhausted",
                "admission_id":"sample-start","run_id":"sample-run","served_account_id":"account-1",
                "credential_id":admitted["account"]["credential_id"],"limit_window":"seven_day",
                "observed_at_ms":NOW});
            if dated {
                observed["resets_at_ms"] = json!(MONDAY);
                observed["resets_at_source"] = json!("header");
            }
            let bound = result(runner, "route.account_observe", &observed).await;
            assert_eq!(bound["observation"]["bound"], true, "{bound}");
        }
        Block::Reserve => reserve_reading("account-1", dated),
    }
    let mut params = json!({"provider":PROVIDER,"model":"model-c",
        "admission_id":"sample-initial","conversation_key":"sample-initial-conversation"});
    if form == Form::Caller {
        params["caller"] = json!({"runner":selected["runner"]["module"]});
    }
    params
}

async fn hold_params(
    subject: &KitSubject,
    runner: &Route,
    selected: &Value,
    block: Block,
    dated: bool,
) -> Value {
    let admitted = admit(runner, selected).await;
    if matches!(block, Block::Reserve) {
        // The replacement login still has quota, but not outside the reserve.
        roster(subject, true).await;
        reserve_reading("account-2", dated);
    }
    let mut params = json!({"mode":"continue","run_id":"sample-run","admission_id":"sample-start",
        "conversation_key":"sample-conversation","previous_decision_id":selected["decision_id"],
        "selection_id":"sample-selection","exhausted":{"credential_id":admitted["account"]["credential_id"],
            "account":"account-1","limit_window":"seven_day","observed_at_ms":NOW}});
    if dated {
        params["exhausted"]["resets_at_ms"] = json!(match block {
            Block::Quota => MONDAY,
            Block::Reserve => FRIDAY,
        });
    }
    params
}

async fn send(route: &Route, params: &Value) -> (Vec<u8>, FrameType, Vec<u8>) {
    let frame = route.request_frame("route.account_for", params);
    let request = frame.body.clone();
    let reply = route.harness.handle(frame).await;
    (request, reply.header.ty, reply.body)
}

fn without_pool_reset(bytes: &[u8]) -> Vec<u8> {
    let raw = std::str::from_utf8(bytes).unwrap();
    let key = r#""pool_reset":"#;
    let mut keys = raw.match_indices(key);
    let Some((start, _)) = keys.next() else {
        return bytes.to_vec();
    };
    assert!(keys.next().is_none(), "more than one snapshot: {raw}");
    let value_start = start + key.len();
    let mut value = serde_json::Deserializer::from_str(&raw[value_start..]).into_iter::<Value>();
    assert!(value.next().unwrap().unwrap().is_object(), "{raw}");
    let end = value_start + value.byte_offset();
    // Keep every byte outside the member and its separator, including key order.
    let (start, end) = if bytes.get(end) == Some(&b',') {
        (start, end + 1)
    } else if start > 0 && bytes[start - 1] == b',' {
        (start - 1, end)
    } else {
        (start, end)
    };
    [&bytes[..start], &bytes[end..]].concat()
}

/// These recordings predate the payer names that an admission now stores. Their
/// callers have none, so only the empty form may appear here.
fn without_unnamed_payer(context: &str) -> String {
    let stored = context.matches("\"spending_attribution\":").count();
    let old = context
        .replace("\"spending_attribution\":{},", "")
        .replace(",\"spending_attribution\":{}", "");
    assert!(
        stored <= 1 && !old.contains("spending_attribution"),
        "{context}"
    );
    old
}

fn stored_effects(harness: &Harness) -> Value {
    use rusqlite::types::ValueRef;
    let db = rusqlite::Connection::open_with_flags(
        harness.store_path(),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let mut effects = serde_json::Map::new();
    for table in [
        "account_admission",
        "account_affinity",
        "account_continue",
        "account_decision",
        "account_observation",
        "account_observation_event",
        "account_pin",
        "block",
        "probe_authorization",
        "routing_v1_admission",
        "routing_v1_decision",
    ] {
        let mut query = db
            .prepare(&format!("SELECT * FROM {table} ORDER BY rowid"))
            .unwrap();
        let columns: Vec<_> = query
            .column_names()
            .into_iter()
            .map(str::to_owned)
            .collect();
        let rows = query
            .query_map([], |row| {
                let mut fields = serde_json::Map::new();
                for (index, column) in columns.iter().enumerate() {
                    // These quota recordings predate billing provenance. No
                    // observation here may acquire a billing marker.
                    if table == "account_observation" && column == "run_only_billing_refusal" {
                        assert_eq!(row.get_ref(index)?, ValueRef::Null);
                        continue;
                    }
                    let value = match row.get_ref(index)? {
                        ValueRef::Null => Value::Null,
                        ValueRef::Integer(value) => json!(value),
                        ValueRef::Real(value) => json!(value),
                        ValueRef::Blob(value) => json!(value),
                        ValueRef::Text(value)
                            if table == "account_continue" && column == "answer_json" =>
                        {
                            json!(String::from_utf8(without_pool_reset(value)).unwrap())
                        }
                        ValueRef::Text(value)
                            if table == "account_decision" && column == "context_json" =>
                        {
                            json!(without_unnamed_payer(std::str::from_utf8(value).unwrap()))
                        }
                        ValueRef::Text(value) => json!(std::str::from_utf8(value).unwrap()),
                    };
                    fields.insert(column.clone(), value);
                }
                Ok(Value::Object(fields))
            })
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        effects.insert(table.into(), json!(rows));
    }
    let holds = harness
        .store()
        .diagnostic_account_holds(NOW as i64)
        .unwrap();
    // Read through the store so the comparison does not depend on whether the
    // history writer has moved a diagnostic hold out of its pending table.
    effects.insert(
        "account_hold".into(),
        json!(holds
            .iter()
            .map(|hold| {
                json!([
                    hold.provider,
                    hold.account_id,
                    hold.credential_id,
                    hold.basis,
                    hold.reset_at,
                    hold.retry_after_s,
                    hold.created_at
                ])
            })
            .collect::<Vec<_>>()),
    );
    Value::Object(effects)
}

fn vector_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/route-pool-reset-v1")
}

fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn sample_file(case: &str, part: &str) -> String {
    format!("{case}.{part}.json")
}

// Captured at 96ea7c743. Each digest covers the request, reply and persisted
// account state, including the saved continuation answer and its retry fields.
fn baseline_digest(case: &str) -> &'static str {
    match case {
        "quota-initial-dated" => "df2490de80af79edce48121aac9fa79be7f5b4f86b4c17cb309fa6578e8614cb",
        "quota-initial-count-only" => {
            "8fed58c04230cb50e53a6812523356624d95763325bd1c5f8d3e4b3b92d487c0"
        }
        "quota-hold-dated" => "1846a79439921492761794de614989b9923df8d06f0e4e94b3871a11b59dfa9a",
        "quota-hold-count-only" => {
            "f4ef85d40d4696e65345ecdc786e61c17ad09e47a24e8674398842f7aa0687be"
        }
        "reserve-initial-dated" => {
            "85d712f62a98c3f6a6182d931eb6a26b6634c4e838d84da9e0f3463fcd9207fb"
        }
        "reserve-initial-count-only" => {
            "ddb5eb8f68710b3eb124ac0e8e7604229301920eea4e05d338157ff0bb352762"
        }
        "reserve-hold-dated" => "5b3895a16be3f8fccef0c1ec91843c756493367bc795290d9dbbb62cdcd6d519",
        "reserve-hold-count-only" => {
            "e3834743c08c02f9f185d9cd7b484d96f4f6250b1f6633e046bc4388affd209d"
        }
        "caller-bearing-initial-dated" => {
            "e15d9872caba9bad2ec8cc3e1faed0db9b98ce8429ef3179a0fd376e06e90f19"
        }
        _ => panic!("no baseline digest for {case}"),
    }
}

#[tokio::test]
async fn pool_reset_recordings_match_handlers_and_pre_extension_state() {
    let recording_base = std::env::var_os("CAPTURE_ROUTE_POOL_RESET_BASELINE").is_some();
    let update = std::env::var_os("UPDATE_ROUTE_POOL_RESET_VECTORS").is_some();
    let directory = vector_dir();
    let mut files = BTreeMap::new();
    for (prefix, block, form) in [
        ("quota-initial", Block::Quota, Form::Initial),
        ("quota-hold", Block::Quota, Form::Hold),
        ("reserve-initial", Block::Reserve, Form::Initial),
        ("reserve-hold", Block::Reserve, Form::Hold),
        ("caller-bearing-initial", Block::Quota, Form::Caller),
    ] {
        for dated in [true, false] {
            if !dated && form == Form::Caller {
                continue;
            }
            let case = format!("{prefix}-{}", if dated { "dated" } else { "count-only" });
            let _clock = crate::InjectedClock::set(NOW);
            let _ids = striatum_store::replay::Inputs::new(NOW as i64).install();
            let subject = subject();
            roster(&subject, false).await;
            let (runner, selected) = select(&subject).await;
            let params = if form == Form::Hold {
                hold_params(&subject, &runner, &selected, block, dated).await
            } else {
                initial_params(&runner, &selected, block, dated, form).await
            };
            let (request, frame, reply) = send(&runner, &params).await;
            let body: Value = serde_json::from_slice(&reply).unwrap();
            let snapshot = if form == Form::Hold {
                assert_eq!(frame, FrameType::Response, "{case}: {body}");
                assert_eq!(body["result"]["kind"], "hold", "{case}: {body}");
                assert_eq!(
                    body["result"]["routing_code"],
                    block.code(),
                    "{case}: {body}"
                );
                if matches!(block, Block::Reserve) {
                    assert!(body["result"]["detail"].is_string(), "{case}: {body}");
                }
                body["result"].get("pool_reset")
            } else {
                assert_eq!(frame, FrameType::Error, "{case}: {body}");
                assert_eq!(body["code"], block.code(), "{case}: {body}");
                body["detail"].get("pool_reset")
            };
            let prior_case = format!("{prefix}-without-member");
            let request_name = sample_file(&prior_case, "request");
            let reply_name = sample_file(&prior_case, "reply");
            let baseline_state = stored_effects(&subject.harness());
            let old_reply = without_pool_reset(&reply);
            let prior_digest =
                digest(&serde_json::to_vec(&json!([request, old_reply, baseline_state])).unwrap());
            if recording_base {
                assert!(
                    snapshot.is_none(),
                    "capture compatibility baselines on 96ea7c743"
                );
                if dated && form != Form::Caller {
                    std::fs::write(directory.join(request_name), &request).unwrap();
                    std::fs::write(directory.join(reply_name), &reply).unwrap();
                }
                println!("{case}: {prior_digest}");
                continue;
            }
            let count = if form == Form::Hold && matches!(block, Block::Reserve) {
                2
            } else {
                1
            };
            let expected = if dated {
                json!({"accounts":count,"resets_at_ms":MONDAY,"limit_window":"seven_day"})
            } else {
                json!({"accounts":count})
            };
            assert_eq!(snapshot, Some(&expected), "{case}: {body}");
            assert_eq!(
                prior_digest,
                baseline_digest(&case),
                "{case}: request, reply or persisted state differs from the pre-extension handler"
            );
            if dated && form != Form::Caller {
                files.insert(request_name, request.clone());
                files.insert(reply_name, old_reply);
            }
            files.insert(sample_file(&case, "request"), request);
            files.insert(sample_file(&case, "reply"), reply);
        }
    }
    if recording_base {
        return;
    }
    for (name, bytes) in &files {
        let path = directory.join(name);
        if update && !name.contains("-without-member.") {
            std::fs::write(&path, bytes).unwrap();
        }
        assert_eq!(&std::fs::read(path).unwrap(), bytes, "{name}");
    }
    files.insert(
        "README.md".into(),
        std::fs::read(directory.join("README.md")).unwrap(),
    );
    let sums: String = files
        .iter()
        .map(|(name, bytes)| format!("{}  {name}\n", digest(bytes)))
        .collect();
    let path = directory.join("SHA256SUMS");
    if update {
        std::fs::write(&path, &sums).unwrap();
    }
    assert_eq!(std::fs::read_to_string(path).unwrap(), sums);
    let present: BTreeSet<_> = std::fs::read_dir(directory)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    assert_eq!(
        present,
        files.into_keys().chain(["SHA256SUMS".into()]).collect()
    );
}

#[tokio::test]
async fn pool_reset_is_genuinely_omitted_for_a_signed_out_hold() {
    let _clock = crate::InjectedClock::set(NOW);
    let _ids = striatum_store::replay::Inputs::new(NOW as i64).install();
    let subject = subject();
    roster(&subject, false).await;
    let (runner, selected) = select(&subject).await;
    let mut params = hold_params(&subject, &runner, &selected, Block::Quota, false).await;
    params["exhausted"]["limit_window"] = json!("signed_out");
    let hold = result(&runner, "route.account_for", &params).await;
    assert_eq!(hold["kind"], "hold", "{hold}");
    assert_eq!(hold["routing_code"], "account_pool_exhausted", "{hold}");
    assert!(hold.get("pool_reset").is_none(), "{hold}");
    assert!(hold["detail"].get("pool_reset").is_none(), "{hold}");
}

#[test]
fn published_quota_refusal_and_saved_reset_hold_still_decode() {
    let old = include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../test-vectors/route-account-refusals-v1/pool_exhausted.json"
    ));
    let refusal: Refusal = serde_json::from_slice(old).unwrap();
    assert_eq!(refusal.code.as_str(), "account_pool_exhausted");
    assert_eq!(refusal.wait_until_ms(), Some(1_800_000_300_000));
    assert_eq!(refusal.limit_window(), Some("seven_day"));
    assert_eq!(PoolReset::from_detail(&refusal.detail), None);

    let old = include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../test-vectors/route-saved-reset-wait-v1/account-continue.reply.json"
    ));
    let body: Value = serde_json::from_slice(old).unwrap();
    let answer: ContinueAnswer = serde_json::from_value(body["result"].clone()).unwrap();
    assert_eq!(answer.wait_until_ms(), Some(1_798_000_005_000));
    assert_eq!(serde_json::to_value(answer).unwrap(), body["result"]);
}

#[test]
fn shared_readers_ignore_malformed_pool_reset_without_changing_retry() {
    let read = |name| -> Value {
        serde_json::from_slice(&std::fs::read(vector_dir().join(name)).unwrap()).unwrap()
    };
    let refusal = read("quota-initial-without-member.reply.json");
    let old_refusal: Refusal = serde_json::from_value(refusal.clone()).unwrap();
    let body = read("reserve-hold-without-member.reply.json");
    let old_hold: ContinueAnswer = serde_json::from_value(body["result"].clone()).unwrap();
    for malformed in [
        json!({"accounts":0}),
        json!({"accounts":"1"}),
        json!({"accounts":1,"resets_at_ms":MONDAY}),
        json!({"accounts":1,"limit_window":"seven_day"}),
        json!({"accounts":1,"resets_at_ms":-1,"limit_window":"seven_day"}),
        json!([]),
    ] {
        let mut bad = refusal.clone();
        bad["detail"]["pool_reset"] = malformed.clone();
        let bad: Refusal = serde_json::from_value(bad).unwrap();
        assert_eq!(PoolReset::from_detail(&bad.detail), None, "{malformed}");
        assert_eq!(bad.code, old_refusal.code, "{malformed}");
        assert_eq!(
            bad.wait_until_ms(),
            old_refusal.wait_until_ms(),
            "{malformed}"
        );

        let mut bad = body["result"].clone();
        bad["pool_reset"] = malformed.clone();
        let bad: ContinueAnswer = serde_json::from_value(bad).unwrap();
        assert_eq!(bad, old_hold, "{malformed}");
    }
}
