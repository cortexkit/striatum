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

        let h = computer(Value::Null);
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
async fn a_wrong_entry_costs_only_itself() {
    advertised_media(async {
        let h = computer(Value::Null);
        let route = h.bind(reserved("colliculus"), None).await;
        for (list, wrong) in [
            (json!("all"), 1),
            (
                json!([{"kind":"transcribe"}, 7, entry(ONLINE), entry("gone")]),
                4,
            ),
        ] {
            declare(&[("colliculus", engines(), list)]);
            let issues = consumers::health()["issues"].clone();
            assert_eq!(issues.as_array().unwrap().len(), wrong, "{issues}");
            assert!(issues[0].as_str().unwrap().contains("colliculus"));
            assert_eq!(pick(&route, &job()).await, ONLINE);
        }
        let list = json!([entry("gone"), entry(LOCAL), entry(LOCAL)]);
        declare(&[("colliculus", engines(), list)]);
        assert_eq!(consumers::health()["issues"].as_array().unwrap().len(), 2);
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
