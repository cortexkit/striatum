-- What requests after a selection act on (its service level, its login rule,
-- its longest wait, who named its model, its price, its task) as one JSON
-- object, beside the binding those requests name. The ledger row that also
-- holds these facts may be pruned long before the binding ends, and a backup
-- leaves it out. NULL means that an older version wrote the row; the facts are
-- then read from the ledger while it still has them.
ALTER TABLE routing_v1_decision ADD COLUMN facts_json TEXT;
