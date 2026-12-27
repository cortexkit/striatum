//! Reader checks for Thalamus `role.describe` replies recorded while a vault
//! sign-in plugin gives Pi and OpenCode 2 a harness-local provider for the paid
//! Gemini API key. Thalamus lists that provider's models only under the fleet
//! provider `google` and asks for the `apikey:google` login, so routing must
//! read them as ordinary Google rows, while Antigravity's sign-in keeps its own
//! `antigravity-*` model ids.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use cortexkit_claustrum_client::{ListedCredential, ScopedCredentialListing};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use striatum_core::ModelFact;
use subc_protocol::FrameType;

use super::super::{DescribeCache, Registry};
use crate::broca_credentials::BrocaCredentials;
use crate::config_policy::RunnerPolicy;
use crate::fusiform_catalog::{decode_catalog_get, PlaneCatalog};
use crate::routing_v1::conformance_tests::{reserved, Harness, Route};

mod unattended_tests;

const MODULE: &str = "thalamus-harness";
const NOW: u64 = 1_800_000_000_000;
const HELLO: &[u8] = include_bytes!(
    "../../../../fixtures/thalamus-antigravity-surfaces-v2/routing-hello-runner.json"
);
/// The only model the recording's stand-in plugin registers.
const PLATFORM: &str = "gemini-platform-fixture";
/// An ordinary Gemini catalog row the harness does not list.
const GEMINI: &str = "gemini-4-carbon";
/// A model id only Antigravity's sign-in may serve.
const ALIAS: &str = "antigravity-gemini-4-carbon";
const CLAUDE: &str = "claude-opus-5-5";
const API_KEY: &str = "apikey:google";
const ANTIGRAVITY: &str = "antigravity:google";
const ANTHROPIC_KEY: &str = "apikey:anthropic";
const HARNESS_PROVIDER: &str = "google-platform";
const CONSUMERS: [&str; 2] = ["prefrontal.mason", "prefrontal.sidekick"];

struct Sample {
    file: &'static str,
    /// The one host the recording configured; every other list is empty.
    host: &'static str,
    bytes: &'static [u8],
    sha256: &'static str,
}

const SAMPLES: [Sample; 4] = [
    Sample {
        file: "harness-less.pi.reply.json",
        host: "pi",
        bytes: include_bytes!(
            "../../../../fixtures/thalamus-serves-google-platform-v1/harness-less.pi.reply.json"
        ),
        sha256: "dcdc91722e910d7a7d5306c3bd7709eac2ac1ba3eece9c845f4f345e19ef4153",
    },
    Sample {
        file: "pi.reply.json",
        host: "pi",
        bytes: include_bytes!(
            "../../../../fixtures/thalamus-serves-google-platform-v1/pi.reply.json"
        ),
        sha256: "9fb5f4355f9d59ba0c090501de6d36b03281f2e7eb4e18075c3b844eb25a6e0e",
    },
    Sample {
        file: "harness-less.opencode2.reply.json",
        host: "opencode2",
        bytes: include_bytes!(
            "../../../../fixtures/thalamus-serves-google-platform-v1/harness-less.opencode2.reply.json"
        ),
        sha256: "ce1d73066525c2c885263211244c91bf17ed4efa0f3778fdec87d2ad7bc4a967",
    },
    Sample {
        file: "opencode2.reply.json",
        host: "opencode2",
        bytes: include_bytes!(
            "../../../../fixtures/thalamus-serves-google-platform-v1/opencode2.reply.json"
        ),
        sha256: "ce1d73066525c2c885263211244c91bf17ed4efa0f3778fdec87d2ad7bc4a967",
    },
];

impl Sample {
    fn reply(&self) -> Value {
        assert_eq!(
            format!("{:x}", Sha256::digest(self.bytes)),
            self.sha256,
            "{}",
            self.file
        );
        serde_json::from_slice(self.bytes).unwrap()
    }
}

fn thalamus_row() -> Value {
    let runner: Value = serde_json::from_slice(HELLO).unwrap();
    json!({
        "module_id":MODULE, "state":"running", "nonce_verified":true,
        "incarnation":format!("{MODULE}-incarnation"), "spawn":1,
        "role_declarations":{"routing/v1":{"runner":runner}}
    })
}

fn policy() -> Vec<RunnerPolicy> {
    serde_json::from_value(json!([{"module":MODULE,"via_vault":true}])).unwrap()
}

/// The same recorded reply without its Google entries: what Thalamus answered
/// before the sign-in plugin added the Gemini API key provider.
fn without_google(reply: &Value) -> Value {
    let mut reply = reply.clone();
    let serves = &mut reply["result"]["serves"];
    serves["generation"] = json!("before-google-platform");
    for list in serves["harnesses"].as_object_mut().unwrap().values_mut() {
        list.as_array_mut()
            .unwrap()
            .retain(|entry| entry["provider"] != "google");
    }
    reply
}

fn facts() -> Vec<ModelFact> {
    [
        ("google", PLATFORM, None),
        ("google", GEMINI, None),
        ("google", ALIAS, Some("antigravity")),
        ("anthropic", CLAUDE, None),
    ]
    .into_iter()
    .map(|(provider, model, method)| {
        let mut fact = crate::tests::fact(provider, model);
        // Only the alias documents an exclusive sign-in; the other rows follow
        // the catalog's rule for undocumented rows, as plain Gemini rows do.
        fact.auth_methods = method.map(|method| vec![method.into()]);
        fact.login_methods_documented = method.is_some();
        if model == PLATFORM {
            // Make the harness's Gemini model the strongest and cheapest
            // route, so only the pin-only setting can keep it from moving an
            // unpinned pick.
            fact.scores.elo = 80.0;
            fact.cost_per_m_tok_out = Some(1.0);
        }
        fact
    })
    .collect()
}

fn listing() -> ScopedCredentialListing {
    ScopedCredentialListing {
        view: "thalamus-google-platform".into(),
        credentials: [
            (
                ANTIGRAVITY,
                "fixture-antigravity-login",
                "google",
                "antigravity",
                "oauth",
            ),
            (API_KEY, "fixture-gemini-key", "google", "apikey", "apikey"),
            (
                ANTHROPIC_KEY,
                "fixture-anthropic-key",
                "anthropic",
                "apikey",
                "apikey",
            ),
        ]
        .into_iter()
        .map(|(id, account, provider, method, kind)| ListedCredential {
            id: id.into(),
            account_id: Some(account.into()),
            state: "active".into(),
            categories: vec!["llm-provider".into()],
            provider_ids: vec![provider.into()],
            serves: vec![provider.into()],
            credential_type: kind.into(),
            auth_method: Some(method.into()),
            ..Default::default()
        })
        .collect(),
        ..Default::default()
    }
}

/// A routing instance whose Thalamus runner answered `reply`, with an
/// Antigravity login, a Gemini API key and an Anthropic API key in the vault,
/// and provider `google` pin-only as the live settings keep it.
fn rig(label: &str, reply: &Value, google_pin_only: bool) -> Arc<Harness> {
    let harness = Harness::new(label);
    let facts = facts();
    harness.install_facts(&facts);
    let catalog = json!({"catalog_version":1, "resolved_at_ms":NOW,
        "login_methods":[{"model":format!("google/{ALIAS}"), "auth_methods":["antigravity"]}],
        "models":facts.iter().map(|fact| (
            format!("{}/{}", fact.provider_id, fact.model_id),
            json!({"existence":"present","capability.tool_call":true}),
        )).collect::<serde_json::Map<_, _>>()
    });
    let snapshot = decode_catalog_get(&serde_json::to_vec(&catalog).unwrap()).unwrap();
    let (updates, cursor) = snapshot.parts();
    harness
        .store()
        .apply_fusiform_catalog(updates, cursor)
        .unwrap();
    harness.edit_config(|config| {
        config["runners"] = json!([{"module":MODULE,"via_vault":true}]);
        config["providers"]["google"]["pin_only"] = json!(google_pin_only);
        for consumer in CONSUMERS {
            config["consumers"][consumer] = json!({
                "owner":"prefrontal", "mode":"demand", "runners":[{"module":MODULE}]
            });
        }
    });

    let mut credentials = BrocaCredentials::default();
    credentials.apply_listing(&listing(), NOW);
    credentials.wire_apis = [
        (format!("google/{PLATFORM}"), "google.generate_content"),
        (format!("google/{GEMINI}"), "google.generate_content"),
        (format!("google/{ALIAS}"), "google.code_assist"),
        (format!("anthropic/{CLAUDE}"), "anthropic.messages"),
    ]
    .into_iter()
    .map(|(route, wire)| (route, wire.to_owned()))
    .collect();
    credentials.wire_api_models = credentials.wire_apis.keys().cloned().collect();
    let payloads: Value =
        serde_json::from_str(include_str!("../../../../fixtures/served-payloads.json")).unwrap();
    credentials.publish_billing_catalog(
        PlaneCatalog::ordinary_test_catalog(&facts)
            .with_wire_apis(&credentials.wire_apis)
            .with_test_refusal(
                "google",
                "antigravity",
                &serde_json::to_vec(&payloads["refused — undeclared google antigravity"]).unwrap(),
            ),
    );
    credentials.catalog_snapshot = Some(snapshot);
    let mut cache = DescribeCache::default();
    let connected = cache.catalog(
        &json!([thalamus_row()]),
        &harness.operator_config().v1_runners(),
        &mut credentials,
        NOW as i64,
    );
    assert!(connected.contains(MODULE), "{connected:?}");
    assert!(cache.reply(MODULE, Some(reply), &mut credentials, NOW as i64));
    credentials.refresh_serving_methods(&Default::default(), &facts, NOW as i64, &[]);
    harness.set_credentials(credentials);
    harness
}

#[test]
fn google_platform_samples_list_their_models_under_google_only() {
    let facts = facts();
    for sample in SAMPLES {
        let case = sample.file;
        let reply = sample.reply();
        let mut credentials = BrocaCredentials::default();
        let mut cache = DescribeCache::default();
        cache.catalog(&json!([thalamus_row()]), &[], &mut credentials, NOW as i64);
        credentials.apply_listing(&listing(), NOW);
        crate::take_operator_warnings();
        assert!(
            cache.reply(MODULE, Some(&reply), &mut credentials, NOW as i64),
            "{case}: the serves answer was refused"
        );
        let warnings = crate::take_operator_warnings();
        assert!(
            warnings
                .iter()
                .all(|warning| !warning.contains("refused")
                    && !warning.contains("invalid capabilities")),
            "{case}: {warnings:?}"
        );
        assert!(
            credentials.runner_service_tiers.contains_key(MODULE),
            "{case}: the service tier facts were dropped"
        );

        let lists: BTreeMap<_, _> = credentials.runner_serves[MODULE]
            .lists(NOW as i64)
            .collect();
        assert_eq!(
            lists.keys().copied().collect::<Vec<_>>(),
            [Some("claude-code"), Some("opencode2"), Some("pi")],
            "{case}"
        );
        // Every recorded entry is kept, in its recorded provider, and nothing
        // else appears.
        for (harness, recorded) in reply["result"]["serves"]["harnesses"].as_object().unwrap() {
            let recorded: Vec<_> = recorded
                .as_array()
                .unwrap()
                .iter()
                .map(|entry| entry["provider"].as_str().unwrap())
                .collect();
            let read: Vec<_> = lists[&Some(harness.as_str())]
                .iter()
                .map(|entry| entry.provider.as_str())
                .collect();
            assert_eq!(read, recorded, "{case}: {harness}");
            let expected: &[&str] = match (harness.as_str(), sample.host) {
                ("pi", "pi") => &["anthropic", "google"],
                (harness, host) if harness == host => &["google"],
                _ => &[],
            };
            assert_eq!(read, expected, "{case}: {harness}");
        }
        let google = lists[&Some(sample.host)]
            .iter()
            .find(|entry| entry.provider == "google")
            .unwrap();
        assert!(!google.all && !google.keyless, "{case}: {google:?}");
        assert_eq!(google.placement(PLATFORM), Some(false), "{case}");
        for unlisted in [GEMINI, ALIAS] {
            assert_eq!(google.placement(unlisted), None, "{case}: {unlisted}");
        }
        let view = format!("{:?}", credentials.runner_serves);
        assert!(!view.contains(HARNESS_PROVIDER), "{case}: {view}");

        // Placement: the listed model runs on Google through the recording's
        // host only. The harness-local provider name never forms a route.
        for harness in ["pi", "opencode2", "claude-code"] {
            let registry =
                Registry::build_for_harness(policy(), &credentials, &facts, NOW, Some(harness));
            let route = format!("google/{PLATFORM}");
            assert_eq!(
                registry.runs(
                    MODULE,
                    striatum_core::RouteId::with_capacity(
                        striatum_core::CapacityId::from_legacy_key(&route).unwrap(),
                        None
                    )
                ),
                harness == sample.host,
                "{case}: {harness} {route}"
            );
            for route in [format!("google/{GEMINI}"), format!("google/{ALIAS}")] {
                assert!(
                    !registry.runs(
                        MODULE,
                        striatum_core::RouteId::with_capacity(
                            striatum_core::CapacityId::from_legacy_key(&route).unwrap(),
                            None
                        )
                    ),
                    "{case}: {harness} {route}"
                );
            }
        }
        assert!(
            !credentials
                .catalog_targets(&facts)
                .keys()
                .chain(credentials.catalog_targets(&facts).values())
                .any(|provider| provider == HARNESS_PROVIDER),
            "{case}"
        );
    }
}

async fn admit(
    runner: &Route,
    id: &str,
    model: &str,
    candidates: Option<&[&str]>,
) -> (FrameType, Value) {
    let mut request = json!({
        "provider":"google", "model":model, "conversation_key":id, "admission_id":id,
    });
    if let Some(candidates) = candidates {
        request["candidates"] = json!({
            "view_digest":"thalamus-google-platform",
            "accounts":candidates.iter().map(|credential| json!({
                "account_id":listing().credentials.iter()
                    .find(|row| row.id == *credential).unwrap().account_id,
                "credential_id":credential,
            })).collect::<Vec<_>>(),
        });
    }
    runner.call("route.account_for", &request).await
}

#[tokio::test]
async fn google_platform_account_for_uses_the_api_key_and_antigravity_keeps_its_models() {
    let _clock = crate::InjectedClock::set(NOW);
    for sample in SAMPLES {
        let case = sample.file;
        let harness = rig("google-platform-account-for", &sample.reply(), true);
        let runner = harness.bind(reserved(MODULE), None).await;
        let mut seen = Vec::new();
        for (model, candidates, expected) in [
            (PLATFORM, None, Some(API_KEY)),
            (PLATFORM, Some(&[API_KEY][..]), Some(API_KEY)),
            (PLATFORM, Some(&[ANTIGRAVITY, API_KEY][..]), Some(API_KEY)),
            (PLATFORM, Some(&[ANTIGRAVITY][..]), None),
            (GEMINI, None, Some(API_KEY)),
            (GEMINI, Some(&[API_KEY][..]), Some(API_KEY)),
            (GEMINI, Some(&[ANTIGRAVITY, API_KEY][..]), Some(API_KEY)),
            (GEMINI, Some(&[ANTIGRAVITY][..]), None),
            (ALIAS, None, Some(ANTIGRAVITY)),
            (ALIAS, Some(&[ANTIGRAVITY, API_KEY][..]), Some(ANTIGRAVITY)),
            (ALIAS, Some(&[API_KEY][..]), None),
        ] {
            let id = format!(
                "{}-{model}-{}",
                seen.len(),
                candidates.map_or(0, <[_]>::len)
            );
            let named = candidates.map_or("none".into(), |list: &[&str]| list.join("+"));
            let (ty, reply) = admit(&runner, &id, model, candidates).await;
            let text = reply.to_string();
            assert!(!text.contains(HARNESS_PROVIDER), "{case}: {text}");
            match expected {
                Some(credential) => {
                    assert_eq!(ty, FrameType::Response, "{case}: {model} {named}: {reply}");
                    assert_eq!(
                        reply["result"]["account"]["credential_id"], credential,
                        "{case}: {model} {named}: {reply}"
                    );
                    assert_eq!(
                        reply["result"]["account"]["provider"], "google",
                        "{case}: {model} {named}: {reply}"
                    );
                }
                None => {
                    // The only logins the runner offered cannot serve this
                    // model, so routing refuses rather than borrow another.
                    assert_eq!(ty, FrameType::Error, "{case}: {model} {named}: {reply}");
                    assert_eq!(
                        reply["code"], "account_unservable",
                        "{case}: {model} {named}: {reply}"
                    );
                    assert_eq!(
                        reply["detail"]["reason"], "candidates_disjoint",
                        "{case}: {model} {named}: {reply}"
                    );
                }
            }
            seen.push(format!(
                "{model} candidates={named}: {}",
                if ty == FrameType::Response {
                    reply["result"]["account"]["credential_id"].to_string()
                } else {
                    format!("{} {}", reply["code"], reply["detail"])
                }
            ));
        }
        println!("{case}:\n  {}", seen.join("\n  "));
    }
}

/// The part of a `route.select` answer that says where the call goes, without
/// per-call ids.
fn pick((ty, reply): (FrameType, Value)) -> Value {
    if ty == FrameType::Response {
        let result = &reply["result"];
        json!({"route":result["route"], "runner":result["runner"]})
    } else {
        json!({"code":reply["code"], "detail":reply["detail"]})
    }
}

async fn picks(harness: &Arc<Harness>, host: &str) -> BTreeMap<String, Value> {
    let caller = harness.bind(reserved("prefrontal"), None).await;
    let mut picks = BTreeMap::new();
    for consumer in CONSUMERS {
        for iq in [0, 30, 60] {
            for selected in [None, Some(host)] {
                let mut request = json!({"consumer":consumer, "requirements":{"iq":iq}});
                if let Some(selected) = selected {
                    request["harness"] = json!(selected);
                }
                let answer = pick(caller.call("route.select", &request).await);
                let key = format!("{consumer} iq={iq} harness={}", selected.unwrap_or("any"));
                picks.insert(key, answer);
            }
        }
    }
    picks
}

async fn head_choices(harness: &Arc<Harness>, selected: &str) -> BTreeMap<String, Value> {
    let caller = harness.bind(reserved("occipital"), None).await;
    let (ty, reply) = caller
        .call(
            "route.head_choices",
            &json!({"runner_module":MODULE, "harness":selected}),
        )
        .await;
    assert_eq!(ty, FrameType::Response, "{selected}: {reply}");
    let text = reply.to_string();
    assert!(!text.contains(HARNESS_PROVIDER), "{selected}: {text}");
    reply["result"]["models"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| {
            (
                format!(
                    "{}/{}",
                    row["provider"].as_str().unwrap(),
                    row["model"].as_str().unwrap()
                ),
                row.clone(),
            )
        })
        .collect()
}

/// One line per pick for the printed report.
fn summary(pick: &Value) -> String {
    match pick.get("route") {
        Some(route) => format!(
            "{}/{} on {}",
            route["provider"].as_str().unwrap(),
            route["model"].as_str().unwrap(),
            pick["runner"]["harness"].as_str().unwrap()
        ),
        None => format!(
            "refused {}/{}",
            pick["code"].as_str().unwrap(),
            pick["detail"]["reason"].as_str().unwrap()
        ),
    }
}

#[tokio::test]
async fn google_platform_serves_keep_unpinned_picks_and_add_one_pin_only_head_choice() {
    let _clock = crate::InjectedClock::set(NOW);
    let mut report = Vec::new();
    for sample in SAMPLES {
        let file = sample.file;
        let reply = sample.reply();
        let before = rig("google-platform-before", &without_google(&reply), true);
        let after = rig("google-platform-after", &reply, true);
        let (old, new) = (
            picks(&before, sample.host).await,
            picks(&after, sample.host).await,
        );
        assert_eq!(
            old.keys().collect::<Vec<_>>(),
            new.keys().collect::<Vec<_>>()
        );
        for (key, earlier) in &old {
            let later = &new[key];
            let case = format!("{file}: {key}");
            assert_ne!(later["route"]["provider"], "google", "{case}: {later}");
            if sample.host == "pi" {
                // Pi still serves Anthropic beside the new Google entry, so
                // every unpinned pick stays where it was.
                assert_eq!(
                    earlier["route"],
                    json!({"provider":"anthropic","model":CLAUDE}),
                    "{case}: {earlier}"
                );
                assert_eq!(later, earlier, "{case}");
            } else {
                // The OpenCode 2 recording serves nothing but the new Google
                // entry, so both sides refuse. Only the refusal reason moves:
                // from no served model to the pin-only exclusion of Google.
                assert_eq!(earlier["code"], "no_route", "{case}: {earlier}");
                assert_eq!(
                    earlier["detail"]["reason"], "missing_capability",
                    "{case}: {earlier}"
                );
                assert_eq!(later["code"], "no_route", "{case}: {later}");
                assert_eq!(
                    later["detail"]["reason"], "no_available_model",
                    "{case}: {later}"
                );
                let excluded: BTreeSet<_> = later["detail"]["rejected"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .filter(|row| row["reason"] == "excluded_by_operator")
                    .map(|row| row["routeKey"].as_str().unwrap())
                    .collect();
                assert!(
                    excluded.contains(format!("google/{PLATFORM}").as_str()),
                    "{case}: {later}"
                );
            }
            report.push(format!(
                "{case}: before {} / after {}",
                summary(earlier),
                summary(later)
            ));
        }

        // Without the pin-only setting the same reply moves unpinned picks to
        // the harness's Gemini model, so the unchanged picks above come from
        // that setting and not from the model never being placed.
        let unpinned = rig("google-platform-unpinned", &reply, false);
        let control = picks(&unpinned, sample.host).await;
        let moved: Vec<_> = control
            .iter()
            .filter(|(_, pick)| pick["route"] == json!({"provider":"google","model":PLATFORM}))
            .map(|(key, _)| key.as_str())
            .collect();
        assert!(!moved.is_empty(), "{file}: {control:?}");
        report.push(format!(
            "{file}: without pin_only, google picked for {moved:?}"
        ));

        for selected in ["pi", "opencode2"] {
            let case = format!("{file}: head_choices {selected}");
            let old = head_choices(&before, selected).await;
            let new = head_choices(&after, selected).await;
            let removed: Vec<_> = old
                .iter()
                .filter(|(key, row)| new.get(*key) != Some(row))
                .collect();
            assert!(removed.is_empty(), "{case}: {removed:?}");
            let added: serde_json::Map<_, _> = new
                .iter()
                .filter(|(key, row)| old.get(*key) != Some(row))
                .map(|(key, row)| (key.clone(), row.clone()))
                .collect();
            let expected_before: &[&str] = if selected == "pi" && sample.host == "pi" {
                &["anthropic/claude-opus-5-5"]
            } else {
                &[]
            };
            assert_eq!(
                old.keys().map(String::as_str).collect::<Vec<_>>(),
                expected_before,
                "{case}"
            );
            // The host's picker gains exactly the harness's Gemini model,
            // marked pin-only and billed per token; the other picker is
            // unchanged.
            let expected_added = if selected == sample.host {
                json!({format!("google/{PLATFORM}"): {
                    "provider":"google", "model":PLATFORM, "billing":"per_token",
                    "pin_only":true, "service_tiers":["standard"], "variants":[]
                }})
            } else {
                json!({})
            };
            assert_eq!(Value::Object(added.clone()), expected_added, "{case}");
            report.push(format!(
                "{case}: before {expected_before:?}, added {}, removed none",
                Value::Object(added)
            ));
        }
    }
    println!("{}", report.join("\n"));
}
