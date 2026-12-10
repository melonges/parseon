ALTER TABLE monitors ADD COLUMN definition JSONB;
CREATE UNIQUE INDEX monitors_manifest_name ON monitors ((definition->'manifest'->>'name'))
    WHERE definition->'manifest'->>'name' IS NOT NULL;
