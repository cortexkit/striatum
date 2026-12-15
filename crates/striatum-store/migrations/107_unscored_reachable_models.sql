CREATE TABLE routing_unscored_reachable_models (
    model TEXT PRIMARY KEY,
    first_seen_ms INTEGER NOT NULL,
    last_seen_ms INTEGER NOT NULL
);

CREATE INDEX routing_unscored_reachable_models_by_last_seen
    ON routing_unscored_reachable_models(last_seen_ms);
