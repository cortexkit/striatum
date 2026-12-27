CREATE TABLE model_spend_state (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    catalog TEXT CHECK (catalog IN ('limits_known', 'complete_without_provider', 'legacy')),
    owner_module_id TEXT CHECK (length(owner_module_id) > 0),
    limits TEXT NOT NULL CHECK (limits IN ('unknown', 'none', 'set')),
    multiple_owners INTEGER NOT NULL CHECK (multiple_owners IN (0, 1)),
    CHECK (limits = 'unknown' OR owner_module_id IS NOT NULL)
);
