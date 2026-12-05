use striatum_core::ModelFact;

pub(crate) fn fixture_model_fact(provider: &str, model: &str) -> ModelFact {
    serde_json::from_value(serde_json::json!({
        "providerID": provider,
        "modelID": model,
        "scores": {"elo": 1500.0, "eq": 1600.0, "speed": 50.0},
        "confidence": "curated",
        "contextWindow": 64_000,
        "costPerMTokOut": 3.0,
        "supportsToolUse": true,
    }))
    .unwrap()
}
