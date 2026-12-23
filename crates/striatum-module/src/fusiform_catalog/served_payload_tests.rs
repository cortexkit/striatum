use super::super::{
    decode, decode_catalog_get, decode_catalog_status, decode_plane_get, CatalogSnapshot,
    FusiformCatalogError, PlaneCatalog, PlaneReply, CONTEXT_OVERRIDE_GOLDEN,
};
use serde::Deserialize;
use serde_json::{json, value::RawValue, Value};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet, HashSet},
    sync::Arc,
};
use striatum_core::BillingRate;

#[path = "ordinary_catalog_rates_tests.rs"]
mod ordinary_catalog_rates;

const GOLDEN: &[u8] = include_bytes!("../../fixtures/served-payloads-710f929f.json");
const ANTIGRAVITY_GOLDEN: &[u8] = include_bytes!("../../fixtures/served-payloads-dd928ca5.json");
const STORE_ONLY_GOLDEN: &[u8] = include_bytes!("../../fixtures/served-payloads-c478bb11.json");
const GEMINI_LIVE_GOLDEN: &[u8] = include_bytes!("../../fixtures/served-payloads-a09bc6cf.json");
const STANDBY_GOLDEN: &[u8] = include_bytes!("../../fixtures/served-payloads-813d6a59.json");
const TIME_WINDOW_GOLDEN: &[u8] = include_bytes!("../../fixtures/served-payloads-62368b98.json");

#[derive(Deserialize)]
struct Case<'a> {
    request: Value,
    #[serde(borrow)]
    response: Option<&'a RawValue>,
    #[serde(borrow)]
    error: Option<&'a RawValue>,
}

impl<'a> Case<'a> {
    fn exchanges(&self, name: &str) -> Vec<(&Value, &'a RawValue)> {
        if let Some(requests) = self.request.as_array() {
            let replies: Vec<&RawValue> =
                serde_json::from_str(self.response.unwrap().get()).unwrap();
            assert_eq!(requests.len(), replies.len(), "{name}");
            requests.iter().zip(replies).collect()
        } else {
            vec![(&self.request, self.response.or(self.error).unwrap())]
        }
    }
}

fn catalog_snapshot(
    request: &Value,
    reply: &[u8],
) -> Result<Arc<CatalogSnapshot>, FusiformCatalogError> {
    if request["arguments"]["paged"] == true {
        let page = decode::CatalogPage::read(reply, true)?;
        assert!(page.next_page_token.is_some());
        page.finish()
    } else {
        decode_catalog_get(reply)
    }
}

fn check(request: &Value, response: &[u8], error: bool) -> Result<(), String> {
    let arguments = &request["arguments"];
    match request["name"].as_str().unwrap() {
        "catalog.get" if arguments["auth_method"].is_string() => {
            let reply = decode_plane_get(response).map_err(|err| err.to_string())?;
            match &reply {
                PlaneReply::Served(page) if !error => {
                    if arguments["provider_id"] != page.plane.provider_id
                        || arguments["auth_method"] != page.plane.auth_method
                    {
                        return Err("Fusiform replied on a different billing plane".into());
                    }
                    if page.plane.provider_id == "opencode-go" {
                        let catalog = PlaneCatalog::default().with_test_plane(response);
                        for (route, family) in [
                            ("opencode-go/deepseek-v4-flash", "openai.chat_completions"),
                            ("opencode-go/qwen3.7-plus", "anthropic.messages"),
                        ] {
                            assert_eq!(catalog.wire_api(route, "apikey"), Some(Some(family)));
                            assert_eq!(catalog.row_serves_wire_api(route, "apikey"), Some(true));
                        }
                    }
                }
                PlaneReply::Refused { code, message } if error => {
                    let expected: Value = serde_json::from_slice(response).unwrap();
                    assert_eq!(expected["code"], *code);
                    assert_eq!(expected["message"], *message);
                }
                other => return Err(format!("wrong plane reply variant: {other:?}")),
            }
        }
        "catalog.get" => {
            assert!(!error);
            let snapshot = catalog_snapshot(request, response).map_err(|err| err.to_string())?;
            let payload: Value = serde_json::from_slice(response).unwrap();
            let models = payload["models"].as_object().unwrap();
            // A reply limited to selected facts can omit existence. Do not apply those rows.
            let partial_rows = models
                .values()
                .filter(|row| row.get("existence").is_none())
                .count();
            assert_eq!(snapshot.retained.len(), partial_rows);
            assert_eq!(snapshot.facts.len(), models.len() - partial_rows);
        }
        "catalog.status" => {
            assert!(!error);
            decode_catalog_status(response).map_err(|err| err.to_string())?;
        }
        "plan.prices" => {
            assert!(!error);
            let prices: Value = serde_json::from_slice(response).map_err(|err| err.to_string())?;
            let rows = prices["prices"]
                .as_array()
                .ok_or("plan.prices reply has no price rows")?;
            let providers: HashSet<String> = rows
                .iter()
                .filter_map(|row| row["provider_id"].as_str().map(str::to_owned))
                .collect();
            let mut credentials = crate::broca_credentials::BrocaCredentials::default();
            credentials.publish_plan_prices(&prices);
            if credentials.subscription_plan_providers() != Some(providers) {
                return Err("published plan prices lost a plan provider".into());
            }
        }
        "quality.grades" => {
            assert!(!error);
            let grades = super::decode(response).map_err(|err| err.to_string())?;
            let expected = if arguments["prefix"] == "local:" {
                super::LocalGrades::from_test_entries(&[(
                    "local:apple/phone-transcriber",
                    "transcription",
                    90.0,
                )])
            } else {
                Default::default()
            };
            assert_eq!(grades, expected);
        }
        other => unreachable!("unselected tool {other}"),
    }
    Ok(())
}

fn check_golden(golden: &[u8], methods: &[&str]) -> BTreeMap<String, usize> {
    let cases: BTreeMap<String, Case<'_>> = serde_json::from_slice(golden).unwrap();
    let mut failures = Vec::new();
    let mut checked = BTreeMap::new();
    for (name, case) in cases {
        // Routing never sends the by-model grade-history query.
        if name == "quality.grades — history" {
            continue;
        }
        for (index, (request, reply)) in case.exchanges(&name).into_iter().enumerate() {
            let method = request["name"].as_str().unwrap();
            if !methods.contains(&method) {
                continue;
            }
            *checked.entry(method.to_owned()).or_insert(0) += 1;
            if let Err(error) = check(request, reply.get().as_bytes(), case.error.is_some()) {
                failures.push(format!("{name} (exchange {}): {error}", index + 1));
            }
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    checked
}

#[test]
fn producer_served_payloads_reader_matrix() {
    assert_eq!(
        format!("{:x}", Sha256::digest(GOLDEN)),
        "0b7e517604cd3974395ad1c3cd11cae5aba02dd2fdac46886479cc4f245a9600"
    );
    assert_eq!(
        check_golden(GOLDEN, &["catalog.get", "catalog.status", "quality.grades"]),
        [
            ("catalog.get".to_owned(), 121),
            ("catalog.status".to_owned(), 3),
            ("quality.grades".to_owned(), 2)
        ]
        .into()
    );
}

#[test]
fn antigravity_golden_catalog_get_reader_matrix() {
    assert_eq!(
        format!("{:x}", Sha256::digest(ANTIGRAVITY_GOLDEN)),
        "864f7f7b4875df644cc02e61d15b8dd25ab9c10423cc8812b6488d14d06b97be"
    );
    assert_eq!(
        check_golden(ANTIGRAVITY_GOLDEN, &["catalog.get"]),
        [("catalog.get".to_owned(), 126)].into()
    );
}

#[test]
fn store_only_golden_reader_matrix() {
    assert_eq!(
        format!("{:x}", Sha256::digest(STORE_ONLY_GOLDEN)),
        "c13863c1aed7311f774b4aff1a9ac24072ab31fa56a75ac74b529f8fe60236db"
    );
    assert_eq!(
        check_golden(
            STORE_ONLY_GOLDEN,
            &["catalog.get", "catalog.status", "quality.grades"]
        ),
        [
            ("catalog.get".to_owned(), 126),
            ("catalog.status".to_owned(), 3),
            ("quality.grades".to_owned(), 2)
        ]
        .into()
    );
}

#[test]
fn context_override_golden_catalog_get_reader_matrix() {
    assert_eq!(
        format!("{:x}", Sha256::digest(CONTEXT_OVERRIDE_GOLDEN)),
        "1d02152e3a81f12eda878df5098dbd332250c004b51a1d03a76b7e47caabde5a"
    );
    assert_eq!(
        check_golden(CONTEXT_OVERRIDE_GOLDEN, &["catalog.get"]),
        [("catalog.get".to_owned(), 140)].into()
    );
}

#[test]
fn media_wave_golden_reader_matrix() {
    let golden = super::super::media_wave_tests::GOLDEN;
    assert_eq!(
        format!("{:x}", Sha256::digest(golden)),
        "2618f34f16463013a6b3fe61168dbb40d3e01cce781d2209f7e9a8f36add0f42"
    );
    assert_eq!(
        check_golden(golden, &["catalog.get", "catalog.status", "quality.grades"]),
        [
            ("catalog.get".to_owned(), 144),
            ("catalog.status".to_owned(), 5),
            ("quality.grades".to_owned(), 2)
        ]
        .into()
    );
}

#[test]
fn media_batch2_golden_reader_matrix() {
    let golden = super::super::media_batch2_tests::AFTER;
    assert_eq!(
        format!("{:x}", Sha256::digest(golden)),
        "e4fce108365b7cb24e0275448d0ff4c7fe1f33a60663e869f5ead024a6b2ac19"
    );
    assert_eq!(
        check_golden(golden, &["catalog.get", "catalog.status", "quality.grades"]),
        [
            ("catalog.get".to_owned(), 158),
            ("catalog.status".to_owned(), 5),
            ("quality.grades".to_owned(), 2)
        ]
        .into()
    );
}

#[test]
fn gemini_live_golden_reader_matrix() {
    assert_eq!(
        format!("{:x}", Sha256::digest(GEMINI_LIVE_GOLDEN)),
        "6a6583f11406d9a861aa8154b96e07920e10afc7f59f7a53c335704c0bd2cf1f"
    );
    assert_eq!(
        check_golden(
            GEMINI_LIVE_GOLDEN,
            &["catalog.get", "catalog.status", "quality.grades"]
        ),
        [
            ("catalog.get".to_owned(), 161),
            ("catalog.status".to_owned(), 5),
            ("quality.grades".to_owned(), 2)
        ]
        .into()
    );
}

#[test]
fn standby_rate_golden_reader_matrix() {
    assert_eq!(
        format!("{:x}", Sha256::digest(STANDBY_GOLDEN)),
        "d02de7013d5c1828823ff7a1bc17b4bfab8eafed6655dd86db35f3976e93c77f"
    );
    assert_eq!(
        check_golden(
            STANDBY_GOLDEN,
            &["catalog.get", "catalog.status", "quality.grades"]
        ),
        [
            ("catalog.get".to_owned(), 162),
            ("catalog.status".to_owned(), 5),
            ("quality.grades".to_owned(), 2)
        ]
        .into()
    );
}

#[test]
fn time_window_golden_reader_matrix() {
    assert_eq!(
        format!("{:x}", Sha256::digest(TIME_WINDOW_GOLDEN)),
        "7dd085efe69f1a58c618b02128e025292ad455b09cc8ee88d9b73f093c25bbe0"
    );
    assert_eq!(
        check_golden(
            TIME_WINDOW_GOLDEN,
            &[
                "catalog.get",
                "catalog.status",
                "plan.prices",
                "quality.grades"
            ]
        ),
        [
            ("catalog.get".to_owned(), 167),
            ("catalog.status".to_owned(), 5),
            ("plan.prices".to_owned(), 11),
            ("quality.grades".to_owned(), 2)
        ]
        .into()
    );
}

/// Removes what the peak-hour capture added to replies that already existed:
/// the `rate.<role>.window.<name>` prices, the `time_windows` schedules and the
/// fact family named in `catalog.status`.
fn without_time_windows(value: &mut Value) {
    match value {
        Value::Object(map) => {
            map.retain(|key, _| {
                key != "time_windows" && !(key.starts_with("rate.") && key.contains(".window."))
            });
            map.values_mut().for_each(without_time_windows);
        }
        Value::Array(items) => {
            items.retain(|item| item.as_str() != Some("rate.<role>.window.<name>"));
            items.iter_mut().for_each(without_time_windows);
        }
        _ => {}
    }
}

#[test]
fn time_window_golden_changes_prior_cases_only_by_peak_hour_additions() {
    let before: BTreeMap<String, Value> = serde_json::from_slice(STANDBY_GOLDEN).unwrap();
    let after: BTreeMap<String, Value> = serde_json::from_slice(TIME_WINDOW_GOLDEN).unwrap();
    let added: Vec<&str> = after
        .keys()
        .filter(|name| !before.contains_key(*name))
        .map(String::as_str)
        .collect();
    assert_eq!(
        added,
        [
            "catalog.get — time windows: DeepSeek before its first schedule",
            "catalog.get — time windows: DeepSeek on Saturday 2026-09-05 02:00Z, every-day schedule",
            "catalog.get — time windows: DeepSeek on Saturday 2026-09-12 02:00Z, weekday schedule",
            "catalog.get — time windows: DeepSeek peak rates and both schedules",
            "catalog.get — time windows: Ollama Cloud scoped to its DeepSeek rows",
            "catalog.history — time windows: DeepSeek peak input rate from its first schedule",
        ]
    );
    let mut changed = Vec::new();
    for (name, old) in &before {
        let mut new = after[name].clone();
        if new != *old {
            changed.push(name.as_str());
        }
        without_time_windows(&mut new);
        assert_eq!(new, *old, "{name}");
    }
    assert_eq!(
        changed,
        [
            "apikey deepseek — cache-write fill",
            "catalog.status",
            "catalog.status — first release pending",
            "catalog.status — older reader skipped curation",
            "catalog.status — previous models.dev database archived",
            "catalog.status — signed store release",
        ]
    );

    // Routing reads every earlier catalog reply, including the DeepSeek plane
    // that gained peak prices, exactly as it read the earlier capture.
    let before: BTreeMap<String, Case<'_>> = serde_json::from_slice(STANDBY_GOLDEN).unwrap();
    let after: BTreeMap<String, Case<'_>> = serde_json::from_slice(TIME_WINDOW_GOLDEN).unwrap();
    let mut compared = 0;
    for (name, old_case) in &before {
        let earlier = old_case.exchanges(name);
        for ((request, old), (_, new)) in earlier.into_iter().zip(after[name].exchanges(name)) {
            let (old, new) = (old.get().as_bytes(), new.get().as_bytes());
            match request["name"].as_str().unwrap() {
                "catalog.get" if request["arguments"]["auth_method"].is_string() => {
                    let old_reply = decode_plane_get(old).unwrap();
                    let mut new_reply = decode_plane_get(new).unwrap();
                    if name == "apikey deepseek \u{2014} cache-write fill" {
                        if let PlaneReply::Served(page) = &mut new_reply {
                            assert_eq!(page.time_windows.len(), 2, "{name}");
                            page.time_windows.clear();
                        }
                    }
                    assert_eq!(old_reply, new_reply, "{name}");
                }
                "catalog.get" => assert_eq!(
                    catalog_snapshot(request, old).unwrap(),
                    catalog_snapshot(request, new).unwrap(),
                    "{name}"
                ),
                "catalog.status" => assert_eq!(
                    decode_catalog_status(old).unwrap().catalog_version,
                    decode_catalog_status(new).unwrap().catalog_version,
                    "{name}"
                ),
                _ => continue,
            }
            compared += 1;
        }
    }
    assert_eq!(compared, 167);
}

/// The base (off-peak) rates of each row in the peak-hour cases. Routing
/// prices these and keeps every `rate.<role>.window.peak` price out of the
/// basket, so a peak price can never stand in for a base, band or mode rate.
const TIME_WINDOW_BASE_RATES: [(&str, &[(&str, f64)]); 3] = [
    (
        "deepseek/deepseek-flash",
        &[
            ("rate.input", 0.15),
            ("rate.cache_read", 0.003),
            ("rate.output", 0.6),
            ("rate.reasoning", 0.6),
        ],
    ),
    (
        "ollama-cloud/deepseek-v4.1-flash",
        &[
            ("rate.input", 0.15),
            ("rate.cache_read", 0.003),
            ("rate.output", 0.6),
        ],
    ),
    (
        "ollama-cloud/kimi-k3",
        &[
            ("rate.input", 3.0),
            ("rate.cache_read", 0.3),
            ("rate.output", 15.0),
        ],
    ),
];

#[test]
fn time_window_cases_read_base_rates_and_keep_peak_rates_out_of_the_basket() {
    let cases: BTreeMap<String, Case<'_>> = serde_json::from_slice(TIME_WINDOW_GOLDEN).unwrap();
    let mut base_read = 0;
    let mut peak_ignored = 0;
    // Case, its schedule count, and per row the number of peak prices served.
    for (name, schedules, rows) in [
        (
            "catalog.get — time windows: DeepSeek before its first schedule",
            0,
            &[("deepseek/deepseek-flash", 0)][..],
        ),
        (
            "catalog.get — time windows: DeepSeek on Saturday 2026-09-05 02:00Z, every-day schedule",
            1,
            &[("deepseek/deepseek-flash", 4)],
        ),
        (
            "catalog.get — time windows: DeepSeek on Saturday 2026-09-12 02:00Z, weekday schedule",
            2,
            &[("deepseek/deepseek-flash", 4)],
        ),
        (
            "catalog.get — time windows: DeepSeek peak rates and both schedules",
            2,
            &[("deepseek/deepseek-flash", 4)],
        ),
        (
            "catalog.get — time windows: Ollama Cloud scoped to its DeepSeek rows",
            1,
            &[
                ("ollama-cloud/deepseek-v4.1-flash", 3),
                ("ollama-cloud/kimi-k3", 0),
            ],
        ),
    ] {
        let [(request, reply)] = cases[name].exchanges(name)[..] else {
            panic!("{name}: expected one exchange");
        };
        let reply = reply.get().as_bytes();
        check(request, reply, false).unwrap();
        let mut payload: Value = serde_json::from_slice(reply).unwrap();
        assert_eq!(
            payload
                .get("time_windows")
                .map_or(0, |windows| windows.as_array().unwrap().len()),
            schedules,
            "{name}"
        );

        // The cases ask for rate facts only, which routing retains unapplied,
        // so each row gets the presence a full read carries.
        let models = payload["models"].as_object_mut().unwrap();
        assert_eq!(models.len(), rows.len(), "{name}");
        for row in models.values_mut() {
            row["existence"] = json!("present");
        }
        let mut stripped = payload.clone();
        without_time_windows(&mut stripped);
        let (payload, stripped) = (
            serde_json::to_vec(&payload).unwrap(),
            serde_json::to_vec(&stripped).unwrap(),
        );
        let with = decode_catalog_get(&payload).unwrap();
        let without = decode_catalog_get(&stripped).unwrap();
        assert!(with.retained.is_empty(), "{name}: no unreadable rows");
        assert_eq!(with.facts, without.facts, "{name}");
        assert_eq!(with.rates, without.rates, "{name}: peak prices changed the basket");
        assert_eq!(with.time_windows.len(), schedules, "{name}");
        let mut with_catalog = PlaneCatalog::default().with_test_catalog(&payload);
        assert_eq!(
            with_catalog
                .time_windows
                .values()
                .map(|entries| entries.len())
                .sum::<usize>(),
            schedules,
            "{name}"
        );
        with_catalog.time_windows.clear();
        assert_eq!(
            with_catalog,
            PlaneCatalog::default().with_test_catalog(&stripped),
            "{name}"
        );

        for (route, peak) in rows {
            let (_, base) = TIME_WINDOW_BASE_RATES
                .iter()
                .find(|(known, _)| known == route)
                .unwrap();
            let expected: BTreeMap<String, BillingRate> = base
                .iter()
                .map(|(key, rate)| ((*key).to_owned(), BillingRate::Priced { rate: *rate }))
                .collect();
            assert_eq!(with.rates[*route].rates, expected, "{name}: {route}");
            assert_eq!(with.input_price(route), Some(base[0].1), "{name}: {route}");
            let fact = with.model(route).unwrap();
            assert_eq!(fact.input_rate, Some(base[0].1), "{name}: {route}");
            base_read += base.len();

            // A peak price stays visible only as rate metadata, beside its base.
            let media = with.media_rates(route).unwrap();
            let peaks: BTreeSet<&str> = media
                .keys()
                .filter(|key| key.ends_with(".window.peak"))
                .map(String::as_str)
                .collect();
            assert_eq!(peaks.len(), *peak, "{name}: {route}");
            for key in peaks {
                let base_key = key.strip_suffix(".window.peak").unwrap();
                assert!(expected.contains_key(base_key), "{name}: {key}");
                assert_eq!(media[key].state.as_deref(), Some("priced"), "{name}: {key}");
                assert_eq!(media[key].unit_price, None, "{name}: {key} is per token");
                peak_ignored += 1;
            }
        }
    }
    assert_eq!((base_read, peak_ignored), (22, 15));
}

#[test]
fn gemini_live_golden_preserves_prior_catalog_facts_except_published_additions() {
    let before: BTreeMap<String, Case<'_>> =
        serde_json::from_slice(super::super::media_batch2_tests::AFTER).unwrap();
    let after: BTreeMap<String, Case<'_>> = serde_json::from_slice(GEMINI_LIVE_GOLDEN).unwrap();
    let mut compared = 0;
    for (name, old_case) in before {
        let earlier = old_case.exchanges(&name);
        if !earlier
            .iter()
            .any(|(request, _)| request["name"] == "catalog.get")
        {
            continue;
        }
        let new_case = &after[&name];
        assert_eq!(old_case.request, new_case.request, "{name}");
        for ((request, old), (_, new)) in earlier.into_iter().zip(new_case.exchanges(&name)) {
            if request["name"] != "catalog.get" {
                continue;
            }
            compared += 1;
            let (old, new) = (old.get().as_bytes(), new.get().as_bytes());
            if request["arguments"]["auth_method"].is_string() {
                assert_eq!(
                    decode_plane_get(old).unwrap(),
                    decode_plane_get(new).unwrap(),
                    "{name}"
                );
                continue;
            }
            let mut actual = catalog_snapshot(request, new).unwrap();
            let expected = match name.as_str() {
                "catalog.get — Antigravity Flash and Argon included as retired" => {
                    // This existence-only query adds the two curated models to the Google page.
                    let mut page = decode::CatalogPage::read(old, true).unwrap();
                    let additions = br#"{
                        "source":"models.dev","catalog_version":0,"resolved_at_ms":-1,
                        "models":{
                            "google/gemini-live-1":{"existence":"present"},
                            "google/gemini-live-duplex-1":{"existence":"present"}
                        },
                        "curated":[
                            {"model":"google/gemini-live-1","auth_methods":["apikey"]},
                            {"model":"google/gemini-live-duplex-1","auth_methods":["apikey"]}
                        ]
                    }"#;
                    page.append(decode::CatalogPage::read(additions, true).unwrap())
                        .unwrap();
                    page.finish().unwrap()
                }
                "catalog.get — cache lifetimes dated openai/gpt-6.1-sol"
                | "catalog.get — cache lifetimes openai/gpt-6.1-sol"
                | "catalog.get — provider default endpoint" => {
                    // The newer producer also publishes combined band/mode prices for Sol.
                    let snapshot = Arc::make_mut(&mut actual);
                    let route = "openai/gpt-6.1-sol";
                    let rates = Arc::make_mut(snapshot.rates.get_mut(route).unwrap());
                    let media = Arc::make_mut(snapshot.media_rates.get_mut(route).unwrap());
                    for (dimension, amounts) in [
                        ("input", [8.0, 2.0, 24.0]),
                        ("cache_read", [0.4, 0.1, 1.2]),
                        ("cache_write", [10.0, 2.5, 30.0]),
                        ("output", [30.0, 7.5, 90.0]),
                    ] {
                        for (mode, rate) in ["fast", "flex", "ultrafast"].into_iter().zip(amounts) {
                            let key = format!("rate.{dimension}.above_context.272000.mode.{mode}");
                            assert_eq!(
                                rates.rates.remove(&key),
                                Some(BillingRate::Priced { rate }),
                                "{name}: {key}"
                            );
                            assert_eq!(
                                media.remove(&key).unwrap().state.as_deref(),
                                Some("priced"),
                                "{name}: {key}"
                            );
                        }
                    }
                    catalog_snapshot(request, old).unwrap()
                }
                _ => catalog_snapshot(request, old).unwrap(),
            };
            assert_eq!(actual, expected, "{name}");
        }
    }
    assert_eq!(compared, 158);
}

#[test]
fn gemini_live_realtime_rows_keep_token_facts_and_metered_rate_metadata() {
    use super::super::RateQuantityKind;

    let capture = super::super::media_batch2_tests::Capture::read(GEMINI_LIVE_GOLDEN);
    for (case, model, input, cache_read, output) in [
        (
            "catalog.get — curated Gemini Live 1",
            "gemini-live-1",
            0.75,
            0.0375,
            4.5,
        ),
        (
            "catalog.get — curated Gemini Live Duplex 1",
            "gemini-live-duplex-1",
            1.5,
            0.075,
            7.5,
        ),
    ] {
        let snapshot = decode_catalog_get(capture.reply(case)).unwrap();
        assert!(snapshot.retained.is_empty(), "{model}: no unreadable rows");
        let [fact] = snapshot.facts.as_slice() else {
            panic!("{model}: expected one decoded row")
        };
        assert_eq!(
            (fact.provider_id.as_str(), fact.model_id.as_str()),
            ("google", model)
        );
        assert!(fact.present);
        assert_eq!(fact.model_type.as_deref(), Some("realtime"));
        assert_eq!(fact.auth_methods.as_deref().unwrap(), ["apikey"]);
        let route = format!("google/{model}");
        let tokens = &snapshot.rates[&route].rates;
        for (key, rate) in [
            ("rate.input", input),
            ("rate.cache_read", cache_read),
            ("rate.output", output),
        ] {
            assert_eq!(tokens[key], BillingRate::Priced { rate }, "{route}: {key}");
        }
        assert_eq!(
            tokens["rate.reasoning"],
            BillingRate::BilledAs {
                key: "rate.output".into()
            }
        );
        let media = snapshot.media_rates(&route).unwrap();
        if model == "gemini-live-1" {
            for key in [
                "rate.input_video",
                "rate.cached_input_image",
                "rate.cached_input_video",
            ] {
                assert!(
                    !tokens.contains_key(key),
                    "{route}: {key} is not a basket dimension"
                );
                assert_eq!(
                    media[key].state.as_deref(),
                    Some("priced"),
                    "{route}: {key}"
                );
                assert_eq!(media[key].unit_price, None, "{route}: {key} is per token");
            }
        } else {
            for (key, price) in [
                ("rate.input_audio.per_second", 0.0015),
                ("rate.input_video.per_second", 0.00175),
            ] {
                assert!(
                    !tokens.contains_key(key),
                    "{route}: {key} is not a basket dimension"
                );
                assert_eq!(
                    media[key].state.as_deref(),
                    Some("priced"),
                    "{route}: {key}"
                );
                assert_eq!(media[key].unit_price, Some(price), "{route}: {key}");
                assert_eq!(media[key].per, Some(1));
                assert_eq!(
                    media[key].increment,
                    RateQuantityKind::Unrecognised(json!("none"))
                );
                assert_eq!(media[key].minimum_quantity, RateQuantityKind::Unspecified);
                assert_eq!(media[key].minimum, None);
            }
        }
    }
}

#[test]
fn captured_context_overrides_stay_in_their_auth_planes() {
    let cases: BTreeMap<String, Case<'_>> =
        serde_json::from_slice(CONTEXT_OVERRIDE_GOLDEN).unwrap();
    let lunar_plane = |name: &str| cases[name].response.unwrap().get().as_bytes();
    let chatgpt = lunar_plane("chatgpt luna — bulk, unfiltered");
    let apikey = lunar_plane("apikey luna — published cache-write");
    let mut planes = PlaneCatalog::default();
    for (reply, method) in [(chatgpt, "chatgpt"), (apikey, "apikey")] {
        let value: Value = serde_json::from_slice(reply).unwrap();
        let PlaneReply::Served(page) = decode_plane_get(reply).unwrap() else {
            panic!("expected a served plane for {method}");
        };
        let models = value["models"].as_object().unwrap();
        assert_eq!(page.rates.len(), models.len(), "{method}");
        assert!(models.keys().all(|model| page.rates.contains_key(model)));
        planes = planes.with_test_plane(reply);
    }

    assert_eq!(
        planes
            .token_limits(&("openai".into(), "chatgpt".into()), "openai/gpt-5.6-luna")
            .and_then(|limits| limits.context),
        Some(872_000)
    );
    assert_eq!(
        planes
            .token_limits(&("openai".into(), "apikey".into()), "openai/gpt-5.6-luna")
            .and_then(|limits| limits.context),
        Some(1_050_000)
    );
}
