use super::*;

fn limits(document: &str) -> ModelLimits {
    let rules: ModelLimits = serde_json::from_str(document).unwrap();
    rules.validate().unwrap();
    rules
}

#[test]
fn model_limits_resolve_each_dimension_by_model_and_longest_dotted_prefix() {
    let rules = limits(
        r#"{
        "p": {"context_tokens": 30, "output_tokens": 20,
              "workloads": {"prefrontal.mason.map": {"context_tokens": 10}}},
        "p/m": {"context_tokens": 90,
                "workloads": {"prefrontal": {"context_tokens": 80},
                              "prefrontal.mason": {"context_tokens": 70}}}
    }"#,
    );
    let resolve = |consumer| rules.resolve("p", "m", Some(100), Some(40), consumer, None, None);
    let mason = resolve("prefrontal.mason.map");
    assert_eq!(
        mason,
        ResolvedLimits {
            context_tokens: Some(70),
            context_source: LimitSource::Rule {
                key: "p/m",
                workload: Some("prefrontal.mason"),
                alfonso: None,
                scoped_layer: None,
            },
            output_tokens: 20,
            output_source: LimitSource::Rule {
                key: "p",
                workload: None,
                alfonso: None,
                scoped_layer: None,
            },
        }
    );
    assert_eq!(resolve("prefrontal.masonary").context_tokens, Some(80));
    assert_eq!(resolve("my.prefrontal.mason").context_tokens, Some(90));
}

#[test]
fn model_limits_use_attributed_alfonso_first_and_fall_through_for_missing_values() {
    let rules = limits(
        r#"{
        "p/m": {"context_tokens": 90, "output_tokens": 30},
        "alfonsos": {"head-a": {"p": {"workloads": {"prefrontal.mason": {"context_tokens": 60}}}}}
    }"#,
    );
    let resolve = |agent| {
        rules.resolve(
            "p",
            "m",
            Some(100),
            Some(40),
            "prefrontal.mason.map",
            agent,
            None,
        )
    };
    let attributed = resolve(Some("head-a"));
    assert_eq!(attributed.context_tokens, Some(60));
    assert_eq!(
        attributed.context_source,
        LimitSource::Rule {
            key: "p",
            workload: Some("prefrontal.mason"),
            alfonso: Some("head-a"),
            scoped_layer: None,
        }
    );
    assert_eq!(attributed.output_tokens, 30);
    assert_eq!(
        attributed.output_source,
        LimitSource::Rule {
            key: "p/m",
            workload: None,
            alfonso: None,
            scoped_layer: None,
        }
    );
    assert_eq!(resolve(Some("head-b")), resolve(None));
    assert_eq!(resolve(None).context_tokens, Some(90));
}

#[test]
fn model_limits_clamp_to_each_planes_catalog_window_and_output() {
    let rules = limits(r#"{"p/m": {"context_tokens": 800000, "output_tokens": 60000}}"#);
    let chatgpt = rules.resolve(
        "p",
        "m",
        Some(500_000),
        Some(32_000),
        "consumer",
        None,
        None,
    );
    let api_key = rules.resolve(
        "p",
        "m",
        Some(1_050_000),
        Some(128_000),
        "consumer",
        None,
        None,
    );
    assert_eq!(chatgpt.context_tokens, Some(500_000));
    assert_eq!(chatgpt.context_source, LimitSource::Catalog);
    assert_eq!(chatgpt.output_tokens, 32_000);
    assert_eq!(chatgpt.output_source, LimitSource::Catalog);
    assert_eq!(api_key.context_tokens, Some(800_000));
    assert_eq!(api_key.output_tokens, 60_000);
    assert_eq!(
        api_key.context_source,
        LimitSource::Rule {
            key: "p/m",
            workload: None,
            alfonso: None,
            scoped_layer: None,
        }
    );
    assert_eq!(api_key.output_source, api_key.context_source);
}

#[test]
fn model_limits_unknown_output_falls_back_unless_a_rule_supplies_it() {
    let empty = ModelLimits::default();
    for (context, output) in [
        (500_000, None),
        (500_000, Some(500_000)),
        (500_000, Some(1_050_000)),
        (16_384, Some(16_384)),
    ] {
        let fallback = empty.resolve("p", "m", Some(context), output, "consumer", None, None);
        assert_eq!(fallback.output_tokens, 32_000);
        assert_eq!(fallback.output_source, LimitSource::Fallback);
    }
    let rules = limits(r#"{"p": {"output_tokens": 64000}}"#);
    let raised = rules.resolve("p", "m", Some(500_000), None, "consumer", None, None);
    assert_eq!(raised.output_tokens, 64_000);
    assert_eq!(
        raised.output_source,
        LimitSource::Rule {
            key: "p",
            workload: None,
            alfonso: None,
            scoped_layer: None,
        }
    );
    let clamped = rules.resolve("p", "m", Some(16_384), Some(20_000), "consumer", None, None);
    assert_eq!(clamped.output_tokens, 16_384);
    assert_eq!(clamped.output_source, LimitSource::Catalog);
}

#[test]
fn scoped_limits_keep_each_leafs_layer_and_project_precedes_workspace() {
    let user = limits(r#"{"p/m":{"context_tokens":80000,"output_tokens":16000}}"#);
    let scoped = limits(
        r#"{
        "p":{"context_tokens":60000},
        "p/m":{"context_tokens":50000,"workloads":{"work":{"output_tokens":8000}}}
    }"#,
    )
    .scoped(|path| match path {
        "/model_limits/p/context_tokens" => Some(Layer::Project),
        "/model_limits/p~1m/context_tokens" | "/model_limits/p~1m/workloads/work/output_tokens" => {
            Some(Layer::Workspace)
        }
        _ => None,
    });
    let resolved: WireLimits = user
        .resolve(
            "p",
            "m",
            Some(100_000),
            Some(20_000),
            "work.child",
            None,
            Some(&scoped),
        )
        .into();
    assert_eq!(
        serde_json::to_value(resolved).unwrap(),
        serde_json::json!({
            "context_tokens":60_000, "output_tokens":8_000,
            "source":{
                "context_tokens":{"from":"rule","level":"project","key":"p"},
                "output_tokens":{"from":"rule","level":"workspace","key":"p/m","workload":"work"}
            }
        })
    );
}
