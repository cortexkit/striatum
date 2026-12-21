-- Set when the catalog marks the model as an interruptible or regional variant
-- (`model.variant_of`). Kept in the store so a restart without the catalog
-- still refuses to pick it automatically.
ALTER TABLE model_facts ADD COLUMN named_only INTEGER NOT NULL DEFAULT 0;
