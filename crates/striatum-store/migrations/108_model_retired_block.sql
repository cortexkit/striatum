CREATE TABLE model_retired_block (
    provider TEXT NOT NULL,
    model TEXT NOT NULL,
    observed_at_ms INTEGER NOT NULL,
    provider_code TEXT NOT NULL,
    status INTEGER CHECK (status BETWEEN 100 AND 599),
    replacement TEXT,
    PRIMARY KEY (provider, model)
);

CREATE TABLE model_retired_event (
    principal TEXT NOT NULL,
    event_id TEXT NOT NULL,
    observation_id TEXT NOT NULL,
    bound INTEGER NOT NULL CHECK (bound IN (0, 1)),
    PRIMARY KEY (principal, event_id)
);
