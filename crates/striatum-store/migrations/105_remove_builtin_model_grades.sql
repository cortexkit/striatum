-- Fusiform supplies model grades. Remove bundled placements and their route
-- state from stores with no catalog cursor or routing decisions so they cannot
-- affect first-load discovery. In stores already in use, clear the placements
-- but keep the catalog facts and route history. Leave overrides and catalog
-- discoveries alone.

DELETE FROM model_route_state
WHERE route_key IN (SELECT route_key FROM model_facts WHERE source IN ('seed', 'migration-023'))
  AND NOT EXISTS (SELECT 1 FROM fusiform_catalog_cursor)
  AND NOT EXISTS (SELECT 1 FROM model_route_decisions)
  AND NOT EXISTS (SELECT 1 FROM routing_v1_decision);

DELETE FROM model_facts
WHERE source IN ('seed', 'migration-023')
  AND NOT EXISTS (SELECT 1 FROM fusiform_catalog_cursor)
  AND NOT EXISTS (SELECT 1 FROM model_route_decisions)
  AND NOT EXISTS (SELECT 1 FROM routing_v1_decision);

UPDATE model_facts
SET scores_json = '{"elo":0.0,"eq":0.0,"speed":0.0}',
    confidence = 'unknown',
    source = 'unscored',
    notes = NULL
WHERE source IN ('seed', 'migration-023');
