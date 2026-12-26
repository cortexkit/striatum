-- What requests after a selection act on (its service level, its login rule,
-- its longest wait, who named its model, its price, its task) as one JSON
-- object, beside the binding those requests name. The ledger row that also
-- holds these facts may be pruned long before the binding ends, and a backup
-- leaves it out. NULL means that an older version wrote the row; the facts are
-- then read from the ledger while it still has them.
ALTER TABLE routing_v1_decision ADD COLUMN facts_json TEXT;

-- Who named the model: routing, request, settings or panel. NULL means an older
-- row, whose explanation says it. It lies behind the compressed scoring detail,
-- which a row keeps for its first days only.
ALTER TABLE model_route_decisions ADD COLUMN model_chosen_by TEXT;
