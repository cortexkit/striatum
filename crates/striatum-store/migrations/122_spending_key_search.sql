CREATE TABLE spending_key_search (
    principal TEXT NOT NULL,
    admission_id TEXT NOT NULL,
    allocator_principal TEXT NOT NULL,
    allocator_admission_id TEXT NOT NULL,
    format INTEGER NOT NULL,
    revision BLOB NOT NULL CHECK (length(revision) = 16),
    touched_at_ms INTEGER NOT NULL,
    body_json TEXT NOT NULL,
    PRIMARY KEY (principal, admission_id),
    UNIQUE (allocator_principal, allocator_admission_id)
) STRICT;

CREATE INDEX spending_key_search_retention
    ON spending_key_search (touched_at_ms, principal, admission_id);
CREATE INDEX spending_key_search_open_cards
    ON spending_approval_issuer (principal, admission_id) WHERE resolved = 0;

-- The same public ID can have a scoped allocator key. Check both name spaces:
-- the replay row can outlive the allocator row, or vice versa.
CREATE TRIGGER spending_key_search_before_insert BEFORE INSERT ON spending_key_search
WHEN EXISTS (SELECT 1 FROM account_admission
             WHERE principal = NEW.allocator_principal AND admission_id = NEW.allocator_admission_id)
  OR EXISTS (SELECT 1 FROM routing_v1_admission
             WHERE principal = NEW.principal AND admission_id = NEW.admission_id)
BEGIN
    SELECT RAISE(IGNORE);
END;

-- The writer removes a readable, outstanding record before inserting the
-- grant, inside the same transaction. An unguarded insert cannot bypass it.
CREATE TRIGGER spending_key_search_before_account_grant BEFORE INSERT ON account_admission
WHEN EXISTS (SELECT 1 FROM spending_key_search
             WHERE allocator_principal = NEW.principal AND allocator_admission_id = NEW.admission_id)
BEGIN
    SELECT RAISE(ABORT, 'outstanding spending key search');
END;

CREATE TRIGGER spending_key_search_before_replay BEFORE INSERT ON routing_v1_admission
WHEN EXISTS (SELECT 1 FROM spending_key_search
             WHERE principal = NEW.principal AND admission_id = NEW.admission_id)
BEGIN
    SELECT RAISE(ABORT, 'outstanding spending key search');
END;
