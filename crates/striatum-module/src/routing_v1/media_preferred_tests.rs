//! A module can name engines on this computer that come first. Nothing else
//! makes a free, ungraded engine win over a good online one.

use super::ranking::{catalog, engine, fence, job};
use super::*;
use crate::routing_v1::consumers;

const LOCAL: &str = "local-large";
const SMALL: &str = "local-small";
const ONLINE: &str = "online";

fn entry(model: &str) -> Value {
    json!({"kind":"transcribe","provider":"media-vendor","model":model})
}

fn declare(modules: &[(&str, Vec<Value>, Value)]) {
    let modules: Vec<_> = modules
        .iter()
        .map(|(module, engines, preferred)| {
            let mut slot = json!({"engines":engines});
            if !preferred.is_null() {
                slot["preferred"] = preferred.clone();
            }
            json!({"module_id":module,"nonce_verified":true,"role_declarations":{
                "media-provider/v1":slot,
                "routing/v1":{"consumers":[{"name":format!("{module}.voice_message")}]}
            }})
        })
        .collect();
    consumers::replace_catalog(&json!(modules));
}

/// Two local engines and a graded online one of Voice and Media.
fn engines() -> Vec<Value> {
    let mut online = engine(ONLINE, false);
    online["languages"] = json!(["en", "tr"]);
    online["bias_limit"] = json!({"unit":"phrases","max":100});
    vec![engine(SMALL, true), engine(LOCAL, true), online]
}

fn computer(preferred: Value) -> Arc<Harness> {
    let h = setup(vec![]);
    declare(&[("colliculus", engines(), preferred)]);
    catalog(&h, &[(ONLINE, "transcription", Some(90.0), Some(1))]);
    h
}

async fn pick(route: &Route, params: &Value) -> String {
    let answer = select(route, params).await;
    let engine = &answer["engine"];
    if engine["local"] == true {
        assert!(answer.get("price").is_none(), "{answer}");
    }
    engine["model"].as_str().unwrap().to_owned()
}

#[tokio::test]
async fn a_listed_engine_comes_before_a_better_one_online_and_the_apps_own() {
    advertised_media(async {
        for level in [None, Some(100)] {
            let mut params = job();
            params["requirements"]["iq"] = json!(level);
            if level.is_none() {
                params["requirements"].as_object_mut().unwrap().remove("iq");
            }
            let mut offered = params.clone();
            offered["caller_local"] = json!([engine("app", true)]);

            let h = computer(json!([entry(LOCAL), entry(SMALL)]));
            let route = h.bind(reserved("colliculus"), None).await;
            assert_eq!(pick(&route, &params).await, LOCAL);
            assert_eq!(pick(&route, &offered).await, LOCAL);
            // An app asks once more without an engine that failed.
            params["exclude"] = json!([format!("media-vendor/{LOCAL}")]);
            assert_eq!(pick(&route, &params).await, SMALL);
            params["exclude"] = json!([
                format!("media-vendor/{LOCAL}"),
                format!("media-vendor/{SMALL}")
            ]);
            assert_eq!(pick(&route, &params).await, ONLINE);

            params.as_object_mut().unwrap().remove("exclude");
            // The list is read anew although the engines are the same.
            declare(&[("colliculus", engines(), json!([entry(SMALL)]))]);
            assert_eq!(pick(&route, &params).await, SMALL);
            // Without the list, a local engine doesn't win by costing nothing.
            for none in [Value::Null, json!([])] {
                declare(&[("colliculus", engines(), none)]);
                assert_eq!(pick(&route, &params).await, ONLINE);
            }
        }
    })
    .await;
}

#[tokio::test]
async fn a_listed_engine_that_cannot_or_may_not_do_the_job_is_passed_over() {
    advertised_media(async {
        let h = computer(json!([entry(LOCAL)]));
        let route = h.bind(reserved("colliculus"), None).await;
        let mut turkish = job();
        turkish["requirements"]["language"] = json!("tr");
        assert_eq!(pick(&route, &turkish).await, ONLINE);

        let mut settings = json!({"not_for":["colliculus"]});
        for expected in [ONLINE, LOCAL] {
            h.edit_config(|config| {
                config["models"][format!("media-vendor/{LOCAL}")] = settings.take();
            });
            assert_eq!(pick(&route, &job()).await, expected);
            settings = json!({});
        }

        // One that keeps failing would make every job wait for its failure. It
        // still does the job when nothing else may.
        fence(&h, LOCAL);
        assert_eq!(pick(&route, &job()).await, ONLINE);
        let mut private = job();
        private["privacy"] = json!("local_only");
        private["exclude"] = json!([format!("media-vendor/{SMALL}")]);
        assert_eq!(pick(&route, &private).await, LOCAL);
    })
    .await;
}

#[tokio::test]
async fn a_pin_and_the_persons_own_order_decide_before_the_list() {
    advertised_media(async {
        let h = computer(json!([entry(LOCAL)]));
        let route = h.bind(reserved("colliculus"), None).await;
        let mut pinned = job();
        pinned["pin"] = json!(format!("media-vendor/{ONLINE}"));
        assert_eq!(pick(&route, &pinned).await, ONLINE);
        h.edit_config(|config| {
            config["consumers"]["colliculus"]["mode"] = json!("ladder");
            config["consumers"]["colliculus"]["ladder"] = json!([
                format!("media-vendor/{SMALL}"),
                format!("media-vendor/{ONLINE}")
            ]);
        });
        assert_eq!(pick(&route, &job()).await, SMALL);
    })
    .await;
}

#[tokio::test]
async fn an_order_that_a_module_declares_comes_after_its_list() {
    advertised_media(async {
        let h = computer(Value::Null);
        let route = h.bind(reserved("colliculus"), None).await;
        let mut params = job();
        params["consumer"] = json!("colliculus.voice_message");
        let mut words = params.clone();
        words["requirements"]["bias"] = json!(true);
        for (preferred, expected, with_words) in [
            (Value::Null, SMALL, ONLINE),
            (json!([entry(LOCAL)]), LOCAL, LOCAL),
        ] {
            let mut slot = json!({"engines":engines()});
            slot["preferred"] = if preferred.is_null() {
                json!([])
            } else {
                preferred
            };
            consumers::replace_catalog(&json!([{
                "module_id":"colliculus","nonce_verified":true,"role_declarations":{
                    "media-provider/v1":slot,
                    "routing/v1":{"consumers":[{"name":"colliculus.voice_message",
                        "kind":"transcribe","ladder":[
                            format!("media-vendor/{SMALL}"), format!("media-vendor/{ONLINE}")]}]}
                }
            }]));
            assert_eq!(consumers::health()["issues"], json!([]));
            assert_eq!(pick(&route, &params).await, expected);
            assert_eq!(pick(&route, &words).await, with_words);
        }
    })
    .await;
}

/// The words of a request reach only an engine with a word list. Another one
/// takes the job when it's named, or when nobody else is left.
#[tokio::test]
async fn an_engine_without_a_word_list_stands_in_only_when_none_with_one_is_left() {
    advertised_media(async {
        let mut words = job();
        words["requirements"]["bias"] = json!(true);
        let mut private = words.clone();
        private["privacy"] = json!("local_only");
        let mut pinned = words.clone();
        pinned["pin"] = json!(format!("media-vendor/{SMALL}"));

        let h = computer(json!([]));
        let route = h.bind(reserved("colliculus"), None).await;
        assert_eq!(pick(&route, &words).await, ONLINE);
        assert_eq!(pick(&route, &pinned).await, SMALL);
        assert!(pick(&route, &private).await.starts_with("local-"));
        let operator = h.bind(json!({"kind":"direct"}), None).await;
        let (frame, preview) = operator.call("route.what_if", &words).await;
        assert_eq!(frame, FrameType::Response, "{preview}");
        let excluded = preview["result"]["results"][0]["excluded"].to_string();
        assert!(
            excluded.contains(LOCAL) && excluded.contains("takes no word list"),
            "{preview}"
        );

        // An online engine without a list never takes such a request.
        let mut plain = engine("online-plain", false);
        plain["languages"] = json!(["en", "tr"]);
        let mut all = engines();
        all.push(plain.clone());
        declare(&[("colliculus", all, json!([entry(LOCAL)]))]);
        assert_eq!(pick(&route, &words).await, LOCAL);
        declare(&[("colliculus", vec![plain], Value::Null)]);
        refuse(&route, &words, "no_route", None).await;
    })
    .await;
}

#[tokio::test]
async fn only_a_module_that_accepts_unused_words_can_take_the_local_fallback() {
    advertised_media(async {
        let h = computer(Value::Null);
        let route = h.bind(reserved("colliculus"), None).await;
        let mut private = job();
        private["privacy"] = json!("local_only");
        private["requirements"]["bias"] = json!(true);
        let mut pinned = private.clone();
        pinned["pin"] = json!(format!("media-vendor/{SMALL}"));
        let mut app = private.clone();
        app["caller_local"] = json!([engine("app", true)]);
        for preferred in [Value::Null, json!([]), Value::Null, json!("all")] {
            // Only the declaration changes, not the engines or the model list.
            declare(&[("colliculus", engines(), preferred.clone())]);
            if preferred.is_null() {
                refuse(&route, &private, "no_route", None).await;
                refuse(&route, &pinned, "pin_unavailable", None).await;
                assert_eq!(pick(&route, &app).await, "app");
            } else {
                assert_eq!(pick(&route, &pinned).await, SMALL);
                assert!(pick(&route, &private).await.starts_with("local-"));
            }
        }
        // Even a malformed list announces support. JSON null is a present
        // member; the fixture helper above uses it to mean omission instead.
        consumers::replace_catalog(&json!([{
            "module_id":"colliculus", "nonce_verified":true, "role_declarations":{
                "media-provider/v1":{"engines":engines(), "preferred":null},
                "routing/v1":{"consumers":[{"name":"colliculus.voice_message"}]}
            }
        }]));
        assert_eq!(pick(&route, &pinned).await, SMALL);
        assert_eq!(consumers::health()["issues"].as_array().unwrap().len(), 1);
    })
    .await;
}

#[tokio::test]
async fn a_wrong_entry_costs_only_itself() {
    advertised_media(async {
        let h = computer(Value::Null);
        let route = h.bind(reserved("colliculus"), None).await;
        for (list, wrong, notes) in [
            (json!("all"), 1, 0),
            (
                json!([{"kind":"transcribe"}, 7, entry(ONLINE), entry("gone")]),
                3,
                1,
            ),
        ] {
            declare(&[("colliculus", engines(), list)]);
            let health = consumers::health();
            let issues = &health["issues"];
            assert_eq!(issues.as_array().unwrap().len(), wrong, "{issues}");
            assert_eq!(health["notes"].as_array().map_or(0, Vec::len), notes);
            assert!(issues[0].as_str().unwrap().contains("colliculus"));
            assert_eq!(pick(&route, &job()).await, ONLINE);
        }
        let list = json!([entry("gone"), entry(LOCAL), entry(LOCAL)]);
        declare(&[("colliculus", engines(), list)]);
        let health = consumers::health();
        assert_eq!(health["issues"], json!([]));
        let notes = health["notes"].as_array().unwrap();
        assert_eq!(notes.len(), 2);
        assert!(notes[0].as_str().unwrap().contains("not_declared"));
        assert!(notes[1].as_str().unwrap().contains("repeated"));
        assert_eq!(pick(&route, &job()).await, LOCAL);
    })
    .await;
}

#[tokio::test]
async fn of_two_modules_with_lists_the_smaller_name_comes_first() {
    advertised_media(async {
        let h = computer(Value::Null);
        h.edit_config(|config| config["consumers"]["scripts"] = json!({"owner":"scripts"}));
        let route = h.bind(reserved("scripts"), None).await;
        let mut params = job();
        params["consumer"] = json!("scripts");
        let one = ("colliculus", engines(), json!([entry(LOCAL)]));
        let other = (
            "another-voice",
            vec![engine("other", true)],
            json!([entry("other")]),
        );
        for modules in [[one.clone(), other.clone()], [other, one]] {
            declare(&modules);
            assert_eq!(pick(&route, &params).await, "other");
        }
    })
    .await;
}

/// What an app gets for a voice message when Voice and Media lists a speech
/// model on this computer first. The retry excludes the first answer's engine.
#[tokio::test]
async fn serving_bytes_match_preferred_engine_vectors() {
    use super::samples::{Samples, NOW};
    const QWEN: &str = "qwen3-asr-1.7b";
    const VOICE: &str = "colliculus.voice_message";
    let _clock = crate::InjectedClock::set(NOW as u64);
    let _ids = striatum_store::replay::Inputs::new(NOW).install();
    advertised_media(async {
        let mut local = engine(QWEN, true);
        local["provider"] = json!("local");
        local["latency_class"] = json!("batch");
        local["languages"] = json!(["de", "en", "tr"]);
        local["max_duration_ms"] = json!(3_600_000);
        local["bias_limit"] = json!({"unit":"phrases","max":30});
        let mut online = engine("example-transcribe", false);
        online["bias_limit"] = json!({"unit":"phrases","max":100});
        let h = setup(vec![]);
        let listed = json!([{"kind":"transcribe","provider":"local","model":QWEN}]);
        let declare = |preferred: Value| {
            consumers::replace_catalog(&json!([{
                "module_id":"colliculus","nonce_verified":true,"role_declarations":{
                    "media-provider/v1":{"engines":[local.clone(), online.clone()],
                        "preferred":preferred},
                    "routing/v1":{"consumers":[
                        {"name":VOICE,"kind":"transcribe","selectors":["callosum"]}]}
                }
            }]));
            assert_eq!(consumers::health()["issues"], json!([]));
        };
        declare(listed);
        catalog(
            &h,
            &[("example-transcribe", "transcription", Some(90.0), Some(1))],
        );
        let phone = h.bind(reserved("callosum"), None).await;
        let mut app = engine("phone-transcriber", true);
        app["provider"] = json!("example-phone");
        let first = json!({"consumer":VOICE,"kind":"transcribe","privacy":"remote_allowed",
            "caller_local":[app],
            "requirements":{"duration_ms":30000,"format":"audio/wav","bias":true}});
        let mut again = first.clone();
        again["exclude"] = json!([format!("local/{QWEN}")]);
        let mut private = first.clone();
        private["privacy"] = json!("local_only");
        private.as_object_mut().unwrap().remove("caller_local");
        let mut nothing = private.clone();
        nothing["exclude"] = again["exclude"].clone();
        let mut elsewhere = first.clone();
        elsewhere.as_object_mut().unwrap().remove("caller_local");

        let mut samples = Samples::default();
        for (name, params, model) in [
            ("on-this-computer-first", &first, Some(QWEN)),
            ("again-without-it", &again, Some("example-transcribe")),
            ("keep-on-my-devices", &private, Some(QWEN)),
            ("keep-on-my-devices-nothing-left", &nothing, None),
        ] {
            let answer = samples.capture(name, &h, &phone, params, model).await;
            if model == Some(QWEN) {
                assert_eq!(
                    answer["result"]["engine"],
                    json!({"provider":"local","model":QWEN,"local":true,
                        "caller_local":false,"module":"colliculus"})
                );
                assert!(answer["result"].get("price").is_none(), "{answer}");
            }
        }
        declare(json!([]));
        let name = "another-computer-that-prefers-online";
        let answer = samples
            .capture(name, &h, &phone, &elsewhere, Some("example-transcribe"))
            .await;
        assert_eq!(answer["result"]["engine"]["local"], false);
        samples.verify_set(
            "route-select-media-preferred-v1",
            "UPDATE_PREFERRED_ENGINE_VECTORS",
        );
    })
    .await;
}
