-- A wall-clock correction can date an admission before its selection. Seek
-- by decision rather than guessing which part of the time index can contain it.
CREATE INDEX IF NOT EXISTS routing_v1_admission_by_decision_time
    ON routing_v1_admission (json_extract(body_json, '$.decision_id'), created_at_ms)
    WHERE json_valid(body_json);
