-- Keep the retention index's time prefix, but let catalog pruning read the
-- selected route without loading the large decision payload for each entry.
DROP INDEX model_route_decisions_created_at_idx;
CREATE INDEX model_route_decisions_created_at_idx
  ON model_route_decisions(created_at, selected_route_key);
