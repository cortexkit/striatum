-- Routing keeps its account state in memory and builds it from
-- account_admission at every start. The table is wide (each row carries the
-- whole reply) and its pages are scattered over a store of many gigabytes, so
-- reading all of it, twice, was most of the start on a slow disk.

-- The admissions that are still open: a few thousand among hundreds of
-- thousands. The load reads their rowids here and then fetches only those rows.
CREATE INDEX account_admission_open
  ON account_admission (state)
  WHERE state IN ('reserved', 'started', 'expired');

-- Every column the load needs of every admission, so that it reads this index
-- instead of the table. Such a read stays complete only while the index holds
-- each selected column: a load that selects another one needs a new index.
-- committed_at comes first because it grows: new rows go to the end, and a
-- change to a recent admission rewrites a page near the end. started_at is
-- stored as it is, although the load only asks whether it is set, because
-- SQLite doesn't reliably match an indexed expression to a selected one.
CREATE INDEX account_admission_history
  ON account_admission (committed_at, principal, conversation_hash, provider, admission_id,
    pin_id, pin_generation, state, admission_valid_until, lease_valid_until, account_id,
    charged, request_bytes, started_at);
