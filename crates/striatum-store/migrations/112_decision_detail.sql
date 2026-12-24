-- The full scoring detail of a decision, compressed: zlib over one JSON object
-- with the members `score`, `quota` and `workload_exclusions`, each present
-- only when the row's own column holds a shortened form of it. The column
-- comes last and only the explain lookup selects it, so other reads of a
-- decision never load its pages. Rows written before this migration keep their
-- full JSON in the text columns and NULL here.
ALTER TABLE model_route_decisions ADD COLUMN detail_z BLOB;
