-- Catalog updates address the model pair across all of its route variants.
CREATE INDEX IF NOT EXISTS model_facts_by_provider_model
    ON model_facts (provider_id, model_id);
