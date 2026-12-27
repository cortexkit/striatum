-- A rendered route can name either a literal model or a reasoning variant of
-- another model. Keep the spelling for external replies, not as the row's identity.
DROP TRIGGER model_facts_inherit_provider_cooldown;
ALTER TABLE model_route_state RENAME TO model_route_state_116;

CREATE TABLE model_route_state (
  route_key TEXT NOT NULL,
  capacity_key TEXT NOT NULL,
  provider_id TEXT NOT NULL,
  model_id TEXT NOT NULL,
  variant TEXT,
  cooldown_until INTEGER,
  quota_exhausted_until INTEGER,
  in_flight_limit INTEGER,
  quota_pressure REAL,
  latency_ema_ms REAL,
  success_ema REAL,
  failure_count INTEGER NOT NULL DEFAULT 0,
  quota_error_count INTEGER NOT NULL DEFAULT 0,
  last_error TEXT,
  last_error_at INTEGER,
  updated_at INTEGER NOT NULL,
  consecutive_terminal_failures INTEGER NOT NULL DEFAULT 0,
  failure_backoff_until INTEGER,
  failure_backoff_reason TEXT,
  wall_class TEXT CHECK (wall_class IN ('quota','billing')),
  wall_observed_at INTEGER,
  wall_unscoped INTEGER NOT NULL DEFAULT 0,
  failure_observed_at INTEGER,
  spelling_only INTEGER NOT NULL DEFAULT 0 CHECK (spelling_only IN (0,1)),
  identity_key TEXT GENERATED ALWAYS AS (CASE WHEN spelling_only=1 THEN json_array(route_key)
    ELSE json_array(provider_id,model_id,variant) END) STORED NOT NULL UNIQUE,
  scope_provider TEXT GENERATED ALWAYS AS (CASE WHEN spelling_only=0 THEN provider_id
    WHEN instr(CAST(route_key AS BLOB),X'2f')>1 THEN CAST(substr(CAST(route_key AS BLOB),1,instr(CAST(route_key AS BLOB),X'2f')-1) AS TEXT)
    END) STORED,
  CHECK (spelling_only=1 OR (provider_id!='' AND instr(provider_id,'/')=0 AND model_id!=''
    AND (variant IS NULL OR variant!='') AND capacity_key=provider_id||'/'||model_id
    AND route_key=capacity_key||COALESCE('/'||variant,'')))
);

-- Use the first slash only to extract the provider. Compare the rest of the
-- exact route/capacity pair as bytes; SQLite text length stops at U+0000.
WITH pairs AS (
  SELECT r.*, instr(CAST(capacity_key AS BLOB),X'2f') AS slash,
    CAST(route_key AS BLOB) AS route_bytes, CAST(capacity_key AS BLOB) AS cap_bytes, r.rowid AS old_rowid
  FROM model_route_state_116 r
), decoded AS (
  SELECT *, slash>1 AND slash<length(cap_bytes) AND
    (route_bytes=cap_bytes OR (length(route_bytes)>length(cap_bytes)+1 AND
      substr(route_bytes,1,length(cap_bytes))=cap_bytes AND substr(route_bytes,length(cap_bytes)+1,1)=X'2f')) AS typed
  FROM pairs
)
INSERT INTO model_route_state(rowid,route_key,capacity_key,provider_id,model_id,variant,
  cooldown_until,quota_exhausted_until,in_flight_limit,quota_pressure,latency_ema_ms,success_ema,
  failure_count,quota_error_count,last_error,last_error_at,updated_at,consecutive_terminal_failures,
  failure_backoff_until,failure_backoff_reason,wall_class,wall_observed_at,wall_unscoped,failure_observed_at,spelling_only)
SELECT old_rowid,route_key,capacity_key,
  CASE WHEN typed THEN CAST(substr(cap_bytes,1,slash-1) AS TEXT) ELSE provider_id END,
  CASE WHEN typed THEN CAST(substr(cap_bytes,slash+1) AS TEXT) ELSE model_id END,
  CASE WHEN NOT typed THEN variant WHEN route_bytes!=cap_bytes THEN CAST(substr(route_bytes,length(cap_bytes)+2) AS TEXT) END,
  cooldown_until,quota_exhausted_until,in_flight_limit,quota_pressure,latency_ema_ms,success_ema,
  failure_count,quota_error_count,last_error,last_error_at,updated_at,consecutive_terminal_failures,
  failure_backoff_until,failure_backoff_reason,wall_class,wall_observed_at,wall_unscoped,failure_observed_at,NOT typed
FROM decoded;

DROP TABLE model_route_state_116;
CREATE INDEX model_route_state_route_idx ON model_route_state(route_key);
CREATE INDEX model_route_state_capacity_idx ON model_route_state(capacity_key);
CREATE INDEX model_route_state_provider_idx ON model_route_state(provider_id);
CREATE INDEX model_route_state_scope_provider_idx ON model_route_state(scope_provider);

CREATE TRIGGER model_facts_inherit_provider_cooldown AFTER INSERT ON model_facts
BEGIN
  INSERT INTO model_route_state(route_key,capacity_key,provider_id,model_id,variant,
    quota_pressure,last_error,last_error_at,updated_at)
  SELECT NEW.route_key,NEW.capacity_key,NEW.provider_id,NEW.model_id,NEW.variant,
    p.quota_pressure,p.last_error,p.last_error_at,NEW.updated_at
  FROM (SELECT 1) LEFT JOIN provider_cooldown_state p ON p.provider_key=NEW.provider_id
  WHERE 1
  ON CONFLICT(identity_key) DO NOTHING;
END;

CREATE TRIGGER model_facts_inherit_replacement_cooldown AFTER UPDATE OF provider_id,model_id,variant ON model_facts
WHEN OLD.provider_id!=NEW.provider_id OR OLD.model_id!=NEW.model_id OR OLD.variant IS NOT NEW.variant
BEGIN
  INSERT INTO model_route_state(route_key,capacity_key,provider_id,model_id,variant,
    quota_pressure,last_error,last_error_at,updated_at)
  SELECT NEW.route_key,NEW.capacity_key,NEW.provider_id,NEW.model_id,NEW.variant,
    p.quota_pressure,p.last_error,p.last_error_at,NEW.updated_at
  FROM (SELECT 1) LEFT JOIN provider_cooldown_state p ON p.provider_key=NEW.provider_id
  WHERE 1
  ON CONFLICT(identity_key) DO NOTHING;
END;

-- Validate references even if neither a state row nor a live block exists.
CREATE TEMP TABLE route_origin_116 (
  old_key TEXT PRIMARY KEY,
  spelling TEXT NOT NULL
) WITHOUT ROWID;
INSERT INTO route_origin_116
SELECT origin_key, route_migration_spelling(origin_key) FROM (
    SELECT origin_key FROM block WHERE kind IN ('route','failure')
    UNION SELECT origin_key FROM probe_authorization WHERE kind IN ('route','failure')
    UNION SELECT origin_key FROM retirement_tombstone WHERE kind IN ('route','failure')
);

CREATE TEMP TABLE route_block_117 (
  id INTEGER PRIMARY KEY,
  kind TEXT NOT NULL,
  old_key TEXT NOT NULL,
  new_key TEXT NOT NULL,
  UNIQUE(kind,old_key), UNIQUE(kind,new_key)
);
INSERT INTO route_block_117
SELECT b.rowid,b.kind,b.origin_key,COALESCE(m.identity_key,json_array(s.spelling))
FROM block b JOIN route_origin_116 s ON s.old_key=b.origin_key
LEFT JOIN model_route_state m ON m.route_key=s.spelling AND m.spelling_only=0
  AND m.provider_id=b.provider AND m.model_id=b.model
WHERE b.kind IN ('route','failure');

CREATE TEMP TABLE route_probe_117 (id INTEGER PRIMARY KEY, new_key TEXT NOT NULL);
INSERT INTO route_probe_117
SELECT p.rowid,COALESCE(b.new_key,json_array(s.spelling))
FROM probe_authorization p JOIN route_origin_116 s ON s.old_key=p.origin_key
LEFT JOIN block old ON old.kind=p.kind AND old.origin_key=p.origin_key
  AND old.evidence=p.evidence AND old.evidence_at=p.evidence_at AND old.claim_generation=p.claim_generation
LEFT JOIN route_block_117 b ON b.id=old.rowid
WHERE p.kind IN ('route','failure');

CREATE TEMP TABLE route_retirement_117 (id INTEGER PRIMARY KEY, new_key TEXT NOT NULL);
INSERT INTO route_retirement_117
SELECT t.rowid,COALESCE(b.new_key,json_array(s.spelling))
FROM retirement_tombstone t JOIN route_origin_116 s ON s.old_key=t.origin_key
LEFT JOIN block old ON old.kind=t.kind AND old.origin_key=t.origin_key
  AND old.evidence=t.evidence AND old.evidence_at=t.evidence_at
LEFT JOIN route_block_117 b ON b.id=old.rowid
WHERE t.kind IN ('route','failure');

-- Rekeying must not run a retirement or overwrite a key that will move later
-- in this same statement. Stage as ["", rowid] first, which cannot match
-- either a one-string legacy key or a three-field structural key.
DROP TRIGGER block_retirement_update;
UPDATE block SET origin_key=json_array('',rowid) WHERE rowid IN (SELECT id FROM route_block_117);
UPDATE probe_authorization SET origin_key=json_array('',rowid) WHERE rowid IN (SELECT id FROM route_probe_117);
UPDATE retirement_tombstone SET origin_key=json_array('',rowid) WHERE rowid IN (SELECT id FROM route_retirement_117);
UPDATE block SET origin_key=r.new_key FROM route_block_117 r WHERE block.rowid=r.id;
UPDATE probe_authorization SET origin_key=r.new_key FROM route_probe_117 r WHERE probe_authorization.rowid=r.id;
UPDATE retirement_tombstone SET origin_key=r.new_key FROM route_retirement_117 r WHERE retirement_tombstone.rowid=r.id;

DROP TRIGGER retirement_tombstone_enforce;
DROP TRIGGER block_retirement_insert;
CREATE TRIGGER retirement_tombstone_enforce AFTER INSERT ON retirement_tombstone
BEGIN
  UPDATE block SET cleared_at=NEW.retired_at,cleared_by='retired',source_present=0,claim_owner=NULL
  WHERE kind=NEW.kind AND origin_key=NEW.origin_key AND evidence=NEW.evidence
    AND (kind NOT IN ('route','failure') OR evidence_at=NEW.evidence_at);
END;
CREATE TRIGGER block_retirement_insert AFTER INSERT ON block
WHEN EXISTS (SELECT 1 FROM retirement_tombstone t
  WHERE t.kind=NEW.kind AND t.origin_key=NEW.origin_key AND t.evidence=NEW.evidence
    AND (NEW.kind NOT IN ('route','failure') OR t.evidence_at=NEW.evidence_at))
BEGIN
  UPDATE block SET
    cleared_at=(SELECT retired_at FROM retirement_tombstone
      WHERE kind=NEW.kind AND origin_key=NEW.origin_key AND evidence=NEW.evidence),
    cleared_by='retired',source_present=0,claim_owner=NULL
  WHERE kind=NEW.kind AND origin_key=NEW.origin_key;
END;
CREATE TRIGGER block_retirement_update AFTER UPDATE OF kind,origin_key,evidence ON block
WHEN EXISTS (SELECT 1 FROM retirement_tombstone t
  WHERE t.kind=NEW.kind AND t.origin_key=NEW.origin_key AND t.evidence=NEW.evidence
    AND (NEW.kind NOT IN ('route','failure') OR t.evidence_at=NEW.evidence_at))
BEGIN
  UPDATE block SET
    cleared_at=(SELECT retired_at FROM retirement_tombstone
      WHERE kind=NEW.kind AND origin_key=NEW.origin_key AND evidence=NEW.evidence),
    cleared_by='retired',source_present=0,claim_owner=NULL
  WHERE kind=NEW.kind AND origin_key=NEW.origin_key;
END;

DROP TABLE route_retirement_117;
DROP TABLE route_probe_117;
DROP TABLE route_block_117;
DROP TABLE route_origin_116;
