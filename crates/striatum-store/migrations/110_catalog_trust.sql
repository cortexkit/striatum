-- The id of the trust record under which the stored model catalog was served.
-- NULL means the catalog was stored before its producer sent ids.
ALTER TABLE fusiform_catalog_cursor ADD COLUMN trust_id TEXT;

-- 1 while the last trust record routing saw was a withdrawal; otherwise NULL.
ALTER TABLE fusiform_catalog_cursor ADD COLUMN trust_withdrawn INTEGER;
