CREATE TABLE spending_release_exclusion (
    issuer TEXT NOT NULL,
    hold_id TEXT NOT NULL,
    principal TEXT NOT NULL,
    request_id TEXT NOT NULL,
    admission_id TEXT NOT NULL,
    written_at_ms INTEGER NOT NULL,
    retain_until_ms INTEGER NOT NULL CHECK (retain_until_ms >= written_at_ms),
    PRIMARY KEY (issuer, hold_id)
);
CREATE INDEX spending_release_exclusion_retention
    ON spending_release_exclusion (retain_until_ms);

CREATE TABLE spending_approval_issuer (
    issuer TEXT NOT NULL,
    principal TEXT NOT NULL,
    admission_id TEXT NOT NULL,
    card_id TEXT NOT NULL,
    spending_request_id TEXT,
    run_admission_id TEXT,
    resolved INTEGER NOT NULL CHECK (resolved IN (0, 1)),
    PRIMARY KEY (issuer, principal, admission_id, card_id)
);

CREATE TABLE spending_recovered_run_hold (
    principal TEXT NOT NULL,
    admission_id TEXT NOT NULL,
    issuer TEXT NOT NULL,
    hold_id TEXT,
    inherited INTEGER NOT NULL CHECK (inherited IN (0, 1)),
    return_until_ms INTEGER CHECK (return_until_ms IS NULL OR (hold_id IS NOT NULL AND inherited = 0)),
    PRIMARY KEY (principal, admission_id)
);
